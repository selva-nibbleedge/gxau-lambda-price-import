const {
  getDbPool,
  createDbConnection,
  readFilesFromS3,
  getDateFromFileName,
} = require("./shared");

// S3 folder path for metrics data
const METRICS_FOLDER_PATH = "gxaustralia/inbound/metrics/";

/**
 * Processes portfolio metrics data and updates product fund overview
 * Updates the "Portfolio Characteristics" info card with latest metrics
 *
 * @param {Object} record - First record from CSV (contains metrics)
 * @param {Object} doc - Daily import document record
 * @param {Object} db - Database connection
 */
const processMetrics = async (record, doc, db) => {
  let transaction;
  try {
    await db.query("BEGIN");
    transaction = true;

    // remove empty keys and values
    const metrics = Object.fromEntries(
      Object.entries(record).filter(
        ([key, value]) => key !== "" && value !== ""
      )
    );
    if (!metrics) {
      throw new Error("No metrics found");
    }

    // Extract product ticker from file path
    // Path format: .../metrics/YYYYMMDD/TICKER_....csv
    const ticker =
      doc.file.split("/").length >= 5
        ? doc.file.split("/")[4].split("_").length > 0
          ? doc.file.split("/")[4].split("_")[0].trim().toUpperCase()
          : null
        : null;

    if (!ticker) {
      throw new Error("Unable to extract ticker from file name");
    }

    const date = getDateFromFileName(doc.file);
    console.log(`Processing metrics for ${ticker} dated ${date}`);

    let notes = "";
    // Find the portfolio characteristics info card
    let portfolioCharacteristics = (
      await db.query(
        `SELECT 
            p.id AS product_id,
            p.ticker,
            info_card.infocard,
            fund_overview.fundoverview
          FROM products p
          LEFT JOIN LATERAL (
            SELECT json_build_object(
              'id', ilc.id,
              'heading', ilc.heading,
              'sub_heading', ilc.sub_heading,
              'internal_id', ilc.internal_id,
              'info_list', COALESCE(json_agg(json_build_object(
                'id', ili.id,
                'label', ili.label,
                'value_type', ili.value_type,
                'text_value', ili.text_value,
                'internal_id', ili.internal_id
              ) ORDER BY ilcc.order), '[]'::json)
            ) AS infocard
            FROM products_cmps pc
            JOIN components_section_fund_overviews csfo ON pc.cmp_id = csfo.id
            JOIN components_section_fund_overviews_cmps csfoc ON csfo.id = csfoc.entity_id
            JOIN components_component_info_list_cards ilc ON csfoc.cmp_id = ilc.id
            LEFT JOIN components_component_info_list_cards_cmps ilcc ON ilcc.entity_id = ilc.id AND ilcc.component_type = 'component.info-list-item'
            LEFT JOIN components_component_info_list_items ili ON ilcc.cmp_id = ili.id
            WHERE pc.entity_id = p.id
              AND pc.component_type = 'section.fund-overview'
              AND pc.field = 'fundOverview'
              AND csfoc.component_type = 'component.info-list-card'
              AND (ilc.heading = 'Portfolio Characteristics' OR ilc.internal_id = 'portfolio-characteristics')
            GROUP BY ilc.id, ilc.heading, ilc.sub_heading, ilc.internal_id
            LIMIT 1
          ) info_card ON TRUE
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
          WHERE p.ticker = $1
          ORDER BY p.id;
          `,
        [ticker]
      )
    ).rows;

    if (portfolioCharacteristics.length === 0) {
      notes = "No product found";
    }

    const missingFundOverviews = portfolioCharacteristics.filter(
      (x) => !x.fundoverview
    );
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

    const missingInfoCards = portfolioCharacteristics.filter(
      (x) => !x.infocard
    );
    const dateStr = (date ? date : new Date()).toLocaleDateString("en-AU", {
      day: "numeric",
      month: "short",
      year: "numeric",
    });

    if (missingInfoCards.length > 0) {
      const inserted = await db.query(
        `
          INSERT INTO components_component_info_list_cards (internal_id, heading, sub_heading)
          SELECT 'portfolio-characteristics', 'Portfolio Characteristics', $1 FROM generate_series(1, $2)
          RETURNING id
        `,
        [`Data as of ${dateStr}`, missingInfoCards.length]
      );

      missingInfoCards.forEach((row, i) => {
        row.infocard = inserted.rows[i];
        row.infocard.info_list = [];
      });

      // Add info card to fund overview
      await db.query(
        `
          INSERT INTO components_section_fund_overviews_cmps (entity_id, component_type, field, cmp_id)
          SELECT * FROM UNNEST($1::integer[], $2::text[], $3::text[], $4::integer[])
        `,
        [
          missingInfoCards.map((r) => r.fundoverview.id),
          missingInfoCards.map(() => "component.info-list-card"),
          missingInfoCards.map(() => "otherInfoList"),
          inserted.rows.map((r) => r.id),
        ]
      );
    }

    const updatedInfoCards = portfolioCharacteristics.filter((x) => x.infocard);
    if (updatedInfoCards.length > 0) {
      await db.query(
        `UPDATE components_component_info_list_cards SET sub_heading = $1 WHERE id = ANY($2::integer[])`,
        [`Data as of ${dateStr}`, updatedInfoCards.map((x) => x.infocard.id)]
      );
    }

    const insertItems = [];
    const updateItems = [];
    const deleteItems = [];

    for (const row of portfolioCharacteristics) {
      console.log("row", row);
      // for each info list item, update the text value with the metric
      const infoItemsToUpdate = (row.infocard.info_list || []).filter((x) =>
        Object.keys(metrics).includes(x.label)
      );
      updateItems.push(
        ...infoItemsToUpdate.map((x) => {
          return {
            id: x.id,
            textValue: metrics[x.label].toString(),
          };
        })
      );

      // remove the info list items that are no longer in the metrics
      const infoItemsToRemove = (row.infocard.info_list || []).filter(
        (x) =>
          !Object.keys(metrics).includes(x.label) &&
          x.label.toLowerCase() !== "date"
      );
      deleteItems.push(...infoItemsToRemove.map((x) => x.id));

      const infoItemsToAdd = Object.keys(metrics).filter(
        (x) =>
          !(row.infocard.info_list || []).find((y) => y.label === x) &&
          x.toLowerCase() !== "date"
      );

      insertItems.push(
        ...infoItemsToAdd.map((x) => {
          return {
            label: x,
            valueType: "Text",
            textValue: metrics[x].toString(),
            internalId: x.toLowerCase().replace(" ", "-"),
            entityId: row.infocard.id,
            order: Object.keys(metrics).findIndex((y) => y === x) + 1,
          };
        })
      );
    }
    console.log("insertItems", insertItems);
    console.log("updateItems", updateItems);
    console.log("deleteItems", deleteItems);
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
        `INSERT INTO components_component_info_list_cards_cmps (entity_id, component_type, field, cmp_id, "order")
        SELECT * FROM UNNEST($1::integer[], $2::text[], $3::text[], $4::integer[], $5::integer[])
      `,
        [
          insertItems.map((x) => x.entityId),
          insertItems.map(() => "component.info-list-item"),
          insertItems.map(() => "infoList"),
          insertedItems.rows.map((x) => x.id),
          insertItems.map((x) => x.order),
        ]
      );
    }

    if (updateItems.length > 0) {
      await db.query(
        `UPDATE components_component_info_list_items SET text_value = new_values.text_value
        FROM (
          SELECT UNNEST($1::integer[]) AS id, UNNEST($2::text[]) AS text_value
        ) AS new_values
        WHERE components_component_info_list_items.id = new_values.id
      `,
        [updateItems.map((x) => x.id), updateItems.map((x) => x.textValue)]
      );
    }

    if (deleteItems.length > 0) {
      await db.query(
        `DELETE FROM components_component_info_list_items WHERE id = ANY($1::integer[])`,
        [deleteItems]
      );
    }

    await db.query(
      `UPDATE products SET updated_at = NOW() WHERE id = ANY($1::integer[])`,
      [portfolioCharacteristics.map((x) => x.product_id)]
    );

    await db.query("COMMIT");
    transaction = false;

    await db.query(
      `UPDATE daily_imports SET processed = true, notes = $1, updated_at = $2 WHERE document_id = $3`,
      [notes, new Date(), doc.document_id]
    );

    console.log(`Successfully processed metrics for ${ticker}`);
  } catch (e) {
    console.error("Error in processMetrics:", e);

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
      METRICS_FOLDER_PATH,
      db,
      processMetrics,
      event.syncId,
      event.isLast
    );

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Metrics data import completed successfully",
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
