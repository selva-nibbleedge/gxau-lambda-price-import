const {
  getDbPool,
  createDbConnection,
  readFilesFromS3,
  parseAsDate,
  getDateFromFileName,
} = require("./shared");

// S3 folder path for distribution yield data
const YIELD_FOLDER_PATH = "gxaustralia/inbound/yield/";

/**
 * Processes distribution yield data and updates product fund overview
 * Updates the "Distribution" info card with latest yield data
 *
 * @param {Array} records - Records from CSV
 * @param {Object} doc - Daily import document record
 * @param {Object} db - Database connection
 */
const processYield = async (records, doc, db) => {
  let transaction;
  try {
    await db.query("BEGIN");
    transaction = true;
    const fileDate = getDateFromFileName(doc.file);
    const yieldRecords = [];
    yieldRecords.push(
      ...records
        .filter((record) => record["Fund"] && record["Date"])
        .map((record) => {
          return {
            fund_id: record["Fund"].trim().toUpperCase(),
            date: record["Date"] ? parseAsDate(record["Date"]) : fileDate,
            "12-Month Yield": record["12 Month Yield"],
            "12-Month Franking Level": record["12 Month Franking Level"],
          };
        })
    );

    console.log(`Processing yield for ${yieldRecords.length} funds`);

    let notes = "";
    // Find the distribution info card
    let distribution = (
      await db.query(
        `SELECT 
          p.id AS product_id,
          p.ticker,
          fund_distribution.funddistribution,
          fund_overview.fundoverview
        FROM products p

        -- Distribution object
        LEFT JOIN LATERAL (
          SELECT json_build_object(
            'id', cfd.id,
            'show_distribution_history', cfd.show_distribution_history,
            'distribution_history_label', cfd.distribution_history_label,
            'show_date_subheading', cfd.show_date_subheading,
            'subheading', cfd.subheading,
            'heading', cfd.heading,
            'info_list', COALESCE(json_agg(json_build_object(
              'id', ili.id,
              'label', ili.label,
              'value_type', ili.value_type,
              'text_value', ili.text_value,
              'internal_id', ili.internal_id
            ) ORDER BY ilcc.order), '[]'::json)
          ) AS funddistribution
          FROM products_cmps pc
          JOIN components_section_fund_overviews csfo ON pc.cmp_id = csfo.id
          JOIN components_section_fund_overviews_cmps csfoc ON csfo.id = csfoc.entity_id 
          JOIN components_component_fund_distributions cfd ON csfoc.cmp_id = cfd.id
          LEFT JOIN components_component_fund_distributions_cmps ilcc ON ilcc.entity_id = cfd.id AND ilcc.component_type = 'component.info-list-item'
          LEFT JOIN components_component_info_list_items ili ON ilcc.cmp_id = ili.id
          WHERE pc.entity_id = p.id
            AND pc.component_type = 'section.fund-overview'
            AND pc.field = 'fundOverview'
            AND csfoc.component_type = 'component.fund-distributions'
          GROUP BY cfd.id, cfd.show_distribution_history, cfd.distribution_history_label, cfd.show_date_subheading, cfd.subheading, cfd.heading
          LIMIT 1
        ) fund_distribution ON TRUE

        -- Fund Overview object
        LEFT JOIN LATERAL (
          SELECT json_build_object(
            'id', csfo.id,
            'content', csfo.content
          ) AS fundoverview
          FROM products_cmps pc
          JOIN components_section_fund_overviews csfo ON pc.cmp_id = csfo.id
          WHERE pc.entity_id = p.id
            AND pc.component_type = 'section.fund-overview'
            AND pc.field = 'fundOverview'
          LIMIT 1
        ) fund_overview ON TRUE

        WHERE p.ticker = ANY($1::text[])
        ORDER BY p.id;
        `,
        [yieldRecords.map((x) => x.fund_id)]
      )
    ).rows;

    if (distribution.length === 0) {
      notes = "No distribution info card found";
    }

    const missingFundOverviews = distribution.filter((x) => !x.fundoverview);
    if (missingFundOverviews.length > 0) {
      const inserted = await db.query(
        `
          INSERT INTO components_section_fund_overviews (content)
          SELECT '' FROM generate_series(1, $1)
          RETURNING id
        `,
        [missingFundOverviews.length]
      );

      // Map back fundOverview to exposure records
      missingFundOverviews.forEach((row, i) => {
        row.fundoverview = inserted.rows[i];
      });

      // Batch insert into products_cmps
      await db.query(
        `
          INSERT INTO products_cmps (entity_id, component_type, field, cmp_id)
          SELECT * FROM UNNEST(
            $1::integer[], $2::text[], $3::text[], $4::integer[]
          )
        `,
        [
          missingFundOverviews.map((r) => r.product_id),
          missingFundOverviews.map(() => "section.fund-overview"),
          missingFundOverviews.map(() => "fundOverview"),
          inserted.rows.map((r) => r.id),
        ]
      );
    }

    const missingDistribution = distribution.filter((x) => !x.funddistribution);

    if (missingDistribution.length > 0) {
      const dates = missingDistribution.map((item) => {
        const yieldRecord = yieldRecords.find(
          (x) => x.fund_id === item.ticker.toUpperCase().trim()
        );
        return yieldRecord
          ? new Date(yieldRecord.date).toLocaleDateString("en-AU", {
              day: "numeric",
              month: "short",
              year: "numeric",
            })
          : null;
      });

      const inserted = await db.query(
        `
          INSERT INTO components_component_fund_distributions (show_distribution_history, distribution_history_label, show_date_subheading, subheading, heading)
          SELECT 'true', 'Distribution History', 'true', 'Data as of ' || date_val, 'Distributions'
          FROM UNNEST($1::text[]) AS date_val
          RETURNING id
        `,
        [dates]
      );

      missingDistribution.forEach((row, i) => {
        row.funddistribution = inserted.rows[i];
      });
    }

    const updatedDistribution = distribution.filter((x) => x.funddistribution);
    const updatedData = updatedDistribution.map((x) => {
      const yieldRecord = yieldRecords.find(
        (record) => record.fund_id === x.ticker.toUpperCase().trim()
      );
      const date = yieldRecord
        ? new Date(yieldRecord.date).toLocaleDateString("en-AU", {
            day: "numeric",
            month: "short",
            year: "numeric",
          })
        : null;
      return {
        id: x.funddistribution.id,
        date: date,
      };
    });
    if (updatedData.length > 0) {
      const ids = updatedData.map((x) => x.id);
      const dates = updatedData.map((x) => x.date);

      await db.query(
        `UPDATE components_component_fund_distributions 
         SET subheading = 'Data as of ' || date_val
         FROM (
           SELECT UNNEST($1::integer[]) AS id_val, 
                  UNNEST($2::text[]) AS date_val
         ) AS updates
         WHERE id = updates.id_val`,
        [ids, dates]
      );
    }

    const insertItems = [];
    const updateItems = [];

    for (const row of distribution) {
      console.log("row", row);
      const yieldRecord = yieldRecords.find(
        (record) => record.fund_id === row.ticker.toUpperCase().trim()
      );
      if (!yieldRecord) {
        continue;
      }

      const infoList = (row.funddistribution.info_list || []).map((x, i) => {
        return {
          ...x,
          order: i + 1,
        };
      });
      const yieldItems = infoList.filter((x) => x.label === "12-Month Yield");
      const frankingItems = infoList.filter(
        (x) => x.label === "12-Month Franking Level"
      );
      const otherItems = infoList.filter(
        (x) =>
          x.label !== "12-Month Yield" && x.label !== "12-Month Franking Level"
      );

      const newItems = [];

      if (yieldItems.length === 0) {
        newItems.push({
          label: "12-Month Yield",
          valueType: "Text",
          textValue: yieldRecord["12-Month Yield"] ?? "N/A",
          internalId: "12-month-yield",
          entityId: row.funddistribution.id,
          order: 1,
        });
      } else {
        updateItems.push(
          ...yieldItems.map((x) => {
            return {
              id: x.id,
              textValue: yieldRecord["12-Month Yield"] ?? "N/A",
              order: x.order,
            };
          })
        );
      }

      if (frankingItems.length === 0) {
        newItems.push({
          label: "12-Month Franking Level",
          valueType: "Text",
          textValue: yieldRecord["12-Month Franking Level"] ?? "N/A",
          internalId: "12-month-franking-level",
          entityId: row.funddistribution.id,
          order: 2,
        });
      } else {
        updateItems.push(
          ...frankingItems.map((x) => {
            return {
              id: x.id,
              textValue: yieldRecord["12-Month Franking Level"] ?? "N/A",
              order: x.order,
            };
          })
        );
      }

      if (newItems.length > 0) {
        insertItems.push(...newItems);
        if (otherItems.length > 0) {
          updateItems.push(
            ...otherItems.map((x) => {
              return {
                id: x.id,
                order: x.order + newItems.length,
              };
            })
          );
        }
      }
    }
    console.log("insertItems", insertItems);
    console.log("updateItems", updateItems);
    if (insertItems.length > 0) {
      const insertedItems = await db.query(
        `INSERT INTO components_component_info_list_items (label, value_type, text_value, internal_id)
        SELECT * FROM UNNEST($1::text[], $2::text[], $3::text[], $4::text[])
        RETURNING id
      `,
        [
          insertItems.map((x) => x.label),
          insertItems.map((x) => x.valueType),
          insertItems.map((x) => x.textValue),
          insertItems.map((x) => x.internalId),
        ]
      );

      // add the info list items to the info card
      await db.query(
        `INSERT INTO components_component_fund_distributions_cmps (entity_id, component_type, field, cmp_id, "order")
        SELECT * FROM UNNEST($1::integer[], $2::text[], $3::text[], $4::integer[], $5::integer[])
      `,
        [
          insertItems.map((x) => x.entityId),
          insertItems.map(() => "component.info-list-item"),
          insertItems.map(() => "otherInfoList"),
          insertedItems.rows.map((x) => x.id),
          insertItems.map((x) => x.order),
        ]
      );
    }

    if (updateItems.length > 0) {
      // Update text values for items that have textValue
      const itemsWithTextValue = updateItems.filter(
        (x) => x.textValue !== undefined
      );
      if (itemsWithTextValue.length > 0) {
        await db.query(
          `UPDATE components_component_info_list_items SET text_value = new_values.text_value
          FROM (
            SELECT UNNEST($1::integer[]) AS id, UNNEST($2::text[]) AS text_value
          ) AS new_values
          WHERE components_component_info_list_items.id = new_values.id
        `,
          [
            itemsWithTextValue.map((x) => x.id),
            itemsWithTextValue.map((x) => x.textValue),
          ]
        );
      }

      // Update the order of the info list items that have order
      const itemsWithOrder = updateItems.filter((x) => x.order !== undefined);
      if (itemsWithOrder.length > 0) {
        await db.query(
          `UPDATE components_component_fund_distributions_cmps SET "order" = new_order.order
          FROM (
            SELECT UNNEST($1::integer[]) AS cmp_id, UNNEST($2::integer[]) AS order
          ) AS new_order
          WHERE components_component_fund_distributions_cmps.cmp_id = new_order.cmp_id
        `,
          [itemsWithOrder.map((x) => x.id), itemsWithOrder.map((x) => x.order)]
        );
      }
    }

    await db.query(
      `UPDATE products SET updated_at = NOW() WHERE id = ANY($1::integer[])`,
      [distribution.map((x) => x.product_id)]
    );

    await db.query("COMMIT");
    transaction = false;

    await db.query(
      `UPDATE daily_imports SET processed = true, notes = $1, updated_at = $2 WHERE document_id = $3`,
      [notes, new Date(), doc.document_id]
    );

    console.log(
      `Successfully processed yield for ${distribution.length} funds`
    );
  } catch (e) {
    console.error("Error in processYield:", e);

    // Rollback transaction if it exists
    if (transaction) {
      try {
        await db.query("ROLLBACK");
      } catch (rollbackError) {
        console.error("Error rolling back transaction:", rollbackError);
      }
    }

    await db.query(
      `UPDATE daily_imports SET processed = false, notes = $1, updated_at = $2 WHERE document_id = $3`,
      [e.toString().substring(0, 1000), new Date(), doc.document_id] // Limit error message length
    );

    throw e; // Re-throw to ensure Lambda reports failure
  }
};

/**
 * Metrics Lambda handler function
 * Establishes database connection and processes metrics data
 */
exports.handler = async (event) => {
  const pool = await getDbPool();
  let client;

  try {
    client = await pool.connect();
    await client.query("SELECT 1");
    console.log("Database connection successful");
    const db = createDbConnection(client);
    await readFilesFromS3(
      YIELD_FOLDER_PATH,
      db,
      processYield,
      event.syncId,
      event.isLast
    );

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Yield data import completed successfully",
      }),
    };
  } catch (error) {
    console.error("Error:", error);
    return {
      statusCode: 500,
      body: JSON.stringify({ error: error.message }),
    };
  } finally {
    if (client) {
      try {
        client.release();
        console.log("Database connection released");
      } catch (releaseError) {
        console.error("Error releasing connection:", releaseError);
      }
    }
  }
};
