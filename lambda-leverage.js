const {
  getDbPool,
  createDbConnection,
  readFilesFromS3,
  getDateFromFileName,
} = require("./shared");

// S3 folder path for leverage data
const LEVERAGE_FOLDER_PATH = "gxaustralia/inbound/leverage/";

/**
 * Processes portfolio leverage/exposure data
 * Updates the "Exposure" info card in fund overview
 *
 * @param {Array} records - Records from CSV
 * @param {Object} doc - Daily import document record
 * @param {Object} db - Database connection
 */
const processLeverage = async (records, doc, db) => {
  let transaction;
  try {
    await db.query("BEGIN");
    transaction = true;

    const date = getDateFromFileName(doc.file);

    const leverageRecords = records
      .filter((record) => record.fundid && record.exposure)
      .map((record) => ({
        ticker: record.fundid.trim().toUpperCase(),
        exposure: record.exposure,
      }));
    const uniqueTickers = [...new Set(leverageRecords.map((r) => r.ticker))];
    const existingProducts = await db.query(
      `SELECT id, ticker FROM products WHERE UPPER(ticker) = ANY($1)`,
      [uniqueTickers]
    );

    const validTickers = new Set(
      existingProducts.rows.map((p) => p.ticker.toUpperCase())
    );
    const validRecords = leverageRecords.filter((r) =>
      validTickers.has(r.ticker)
    );
    const tickers = validRecords.map((r) => r.ticker);

    let notes = "";

    if (validRecords.length > 0) {
      // Find the exposure info card
      let exposure = (
        await db.query(
          `SELECT 
            p.id AS product_id,
            p.ticker,
            info_card.infoCard,
            fund_overview.fundOverview
          FROM products p
          LEFT JOIN LATERAL (
            SELECT json_build_object(
              'id', ilc.id,
              'heading', ilc.heading,
              'sub_heading', ilc.sub_heading,
              'internal_id', ilc.internal_id,
              'info_list', COALESCE(json_agg(
                json_build_object(
                  'id', ili.id,
                  'label', ili.label,
                  'value_type', ili.value_type,
                  'text_value', ili.text_value,
                  'internal_id', ili.internal_id
                ) ORDER BY ilcc.order
              ) FILTER (WHERE ili.id IS NOT NULL), '[]'::json)
            ) AS infoCard
            FROM products_cmps pc
            JOIN components_section_fund_overviews csfo ON pc.cmp_id = csfo.id
            JOIN components_section_fund_overviews_cmps csfoc ON csfo.id = csfoc.entity_id 
            JOIN components_component_info_list_cards ilc ON csfoc.cmp_id = ilc.id
            LEFT JOIN components_component_info_list_cards_cmps ilcc 
              ON ilcc.entity_id = ilc.id AND ilcc.component_type = 'component.info-list-item'
            LEFT JOIN components_component_info_list_items ili ON ilcc.cmp_id = ili.id
            WHERE pc.entity_id = p.id
              AND pc.component_type = 'section.fund-overview'
              AND pc.field = 'fundOverview'
              AND csfoc.component_type = 'component.info-list-card'
              AND (ilc.heading = 'Exposure' OR ilc.internal_id = 'exposure')
            GROUP BY ilc.id
            LIMIT 1
          ) info_card ON TRUE
          LEFT JOIN LATERAL (
            SELECT json_build_object(
              'id', csfo.id,
              'content', csfo.content
            ) AS fundOverview
            FROM products_cmps pc
            JOIN components_section_fund_overviews csfo ON pc.cmp_id = csfo.id
            WHERE pc.entity_id = p.id
              AND pc.component_type = 'section.fund-overview'
              AND pc.field = 'fundOverview'
            LIMIT 1
          ) fund_overview ON TRUE
          WHERE p.ticker = ANY($1::text[])
          ORDER BY p.id;`,
          [tickers]
        )
      ).rows;

      if (exposure.length < validRecords.length) {
        notes = `Product not found`;
      }

      console.log(exposure);
      const missingFundOverviews = exposure.filter((r) => !r.fundoverview);
      if (missingFundOverviews.length > 0) {
        console.log("missing fund overviews", missingFundOverviews);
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

      const missingInfoCards = exposure.filter((r) => !r.infocard);
      const dateStr = (date ? date : new Date()).toLocaleDateString("en-AU", {
        day: "numeric",
        month: "short",
        year: "numeric",
      });

      if (missingInfoCards.length > 0) {
        console.log("missing info cards", missingInfoCards);
        const inserted = await db.query(
          `
            INSERT INTO components_component_info_list_cards (internal_id, heading, sub_heading)
            SELECT 'exposure', 'Exposure', $1 FROM generate_series(1, $2)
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

      const updatedInfoCards = exposure.filter((r) => r.infocard);
      if (updatedInfoCards.length > 0) {
        console.log("updated info cards", updatedInfoCards);
        await db.query(
          `UPDATE components_component_info_list_cards SET sub_heading = $1 WHERE id = ANY($2::integer[])`,
          [`Data as of ${dateStr}`, updatedInfoCards.map((x) => x.infocard.id)]
        );
      }

      const insertItems = [];
      const updateItems = [];

      for (const row of exposure) {
        const record = validRecords.find((r) => r.ticker === row.ticker);
        const exposureValue =
          (parseFloat(record.exposure) * 100).toFixed(2) + "%";

        const existingItem = row.infocard?.info_list?.find(
          (x) =>
            x.label === "Current Portfolio Exposure" ||
            x.internalId === "current-portfolio-exposure"
        );

        if (existingItem) {
          updateItems.push({
            id: existingItem.id,
            textValue: exposureValue,
          });
        } else {
          insertItems.push({
            label: "Current Portfolio Exposure",
            valueType: "Text",
            textValue: exposureValue,
            internalId: "current-portfolio-exposure",
            entityId: row.infocard.id,
          });
        }
      }

      if (insertItems.length > 0) {
        const insertedItems = await db.query(
          `
          INSERT INTO components_component_info_list_items (label, value_type, text_value, internal_id)
          SELECT * FROM UNNEST (
            $1::text[], $2::text[], $3::text[], $4::text[]
          )
          RETURNING id
        `,
          [
            insertItems.map((i) => i.label),
            insertItems.map((i) => i.valueType),
            insertItems.map((i) => i.textValue),
            insertItems.map((i) => i.internalId),
          ]
        );

        await db.query(
          `
          INSERT INTO components_component_info_list_cards_cmps (entity_id, component_type, field, cmp_id)
          SELECT * FROM UNNEST($1::integer[], $2::text[], $3::text[], $4::integer[])
        `,
          [
            insertItems.map((i) => i.entityId),
            insertItems.map(() => "component.info-list-item"),
            insertItems.map(() => "infoList"),
            insertedItems.rows.map((i) => i.id),
          ]
        );
      }

      if (updateItems.length > 0) {
        await db.query(
          `
          UPDATE components_component_info_list_items
          SET text_value = new_values.text_value
          FROM (
            SELECT UNNEST($1::integer[]) AS id, UNNEST($2::text[]) AS text_value
          ) AS new_values
          WHERE components_component_info_list_items.id = new_values.id
        `,
          [updateItems.map((i) => i.id), updateItems.map((i) => i.textValue)]
        );
      }

      await db.query(
        `
        UPDATE products SET updated_at = NOW() WHERE ticker = ANY($1::text[]) 
      `,
        [tickers]
      );

      await db.query("COMMIT");
      transaction = false;

      await db.query(
        `UPDATE daily_imports SET processed = true, notes = $1, updated_at = $2 WHERE document_id = $3`,
        [notes, new Date(), doc.document_id]
      );
    } else {
      await db.query("COMMIT");
      transaction = false;
      await db.query(
        `UPDATE daily_imports SET processed = true, notes = $1, updated_at = $2 WHERE document_id = $3`,
        ["No valid records to process", new Date(), doc.document_id]
      );
    }
  } catch (e) {
    console.error("Error in processLeverage:", e);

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
 * Leverage Lambda handler function
 * Establishes database connection and processes leverage data
 */
exports.handler = async (event) => {
  const pool = getDbPool();
  let client;

  try {
    client = await pool.connect();
    await client.query("SELECT 1");
    console.log("Database connection successful");
    const db = createDbConnection(client);
    await readFilesFromS3(
      LEVERAGE_FOLDER_PATH,
      db,
      processLeverage,
      event.syncId,
      event.isLast
    );

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Leverage data import completed successfully",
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
