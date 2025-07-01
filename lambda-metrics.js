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
  try {
    const metrics = record; // Metrics uses first record only
    if (!metrics) {
      throw new Error("No metrics found");
    }

    // Extract product ticker from file path
    // Path format: .../metrics/YYYYMMDD/TICKER_....csv
    const ticker =
      doc.file.split("/").length >= 5
        ? doc.file.split("/")[4].split("_").length > 0
          ? doc.file.split("/")[4].split("_")[0]
          : null
        : null;

    if (!ticker) {
      throw new Error("Unable to extract ticker from file name");
    }

    const date = getDateFromFileName(doc.file);
    console.log(`Processing metrics for ${ticker} dated ${date}`);

    // Find the product with component population (can be draft or published)
    const product = (
      await db.query(
        `SELECT * FROM products WHERE LOWER(ticker) = LOWER($1) LIMIT 1`,
        [ticker]
      )
    ).rows[0];

    if (!product) {
      throw new Error(
        `No corresponding product was found for ticker: ${ticker}`
      );
    }

    // Find the portfolio characteristics info card
    let portfolioCharacteristics = (
      await db.query(
        `SELECT 
          p.id as product_id,
          p.ticker,
          (
            SELECT json_build_object(
              'id', ilc.id,
              'heading', ilc.heading,
              'sub_heading', ilc.sub_heading,
              'internal_id', ilc.internal_id,
              'info_list', COALESCE(
                (SELECT json_agg(
                  json_build_object(
                    'id', ili.id,
                    'label', ili.label,
                    'value_type', ili.value_type,
                    'text_value', ili.text_value,
                    'internal_id', ili.internal_id
                  ) ORDER BY ilcc.order
                )
                FROM components_component_info_list_cards_cmps ilcc
                INNER JOIN components_component_info_list_items ili ON ilcc.cmp_id = ili.id
                WHERE ilcc.entity_id = ilc.id 
                  AND ilcc.component_type = 'component.info-list-item'
                ), '[]'::json
              )
            )
            FROM products_cmps pc
            JOIN components_section_fund_overviews csfo ON pc.cmp_id = csfo.id
            JOIN components_section_fund_overviews_cmps csfoc ON csfo.id = csfoc.entity_id 
            JOIN components_component_info_list_cards ilc ON csfoc.cmp_id = ilc.id
            WHERE pc.entity_id = p.id 
              AND pc.component_type = 'section.fund-overview' 
              AND pc.field = 'fundOverview'
              AND csfoc.component_type = 'component.info-list-card'
              AND (ilc.heading = 'Portfolio Characteristics' OR ilc.internal_id = 'portfolio-characteristics')
            LIMIT 1
          ) as infoCard,
          (
            SELECT json_build_object(
              'id', csfo.id,
              'content', csfo.content
            )
            FROM products_cmps pc
            JOIN components_section_fund_overviews csfo ON pc.cmp_id = csfo.id
            WHERE pc.entity_id = p.id 
              AND pc.component_type = 'section.fund-overview' 
              AND pc.field = 'fundOverview'
            LIMIT 1
          ) as fundOverview
        FROM products p
        WHERE p.document_id = $1
        ORDER BY p.id;`,
        [product.document_id]
      )
    ).rows;

    for (const row of portfolioCharacteristics) {
      console.log("product", row);
      if (!row.product_id) {
        throw new Error(
          `No product_id found when searching for portfolio characteristics`
        );
      }

      if (!row.infocard) {
        let fundOverview = row.fundoverview;
        if (!fundOverview) {
          // create a new fund overview
          fundOverview = (
            await db.query(
              `INSERT INTO components_section_fund_overviews (content) VALUES ($1) RETURNING *`,
              [""]
            )
          ).rows[0];

          // add the fund overview to the product
          await db.query(
            `INSERT INTO products_cmps (entity_id, component_type, field, cmp_id) VALUES ($1, $2, $3, $4)`,
            [
              row.product_id,
              "section.fund-overview",
              "fundOverview",
              fundOverview.id,
            ]
          );
        }

        // create a new info card
        const infoCard = (
          await db.query(
            `INSERT INTO components_component_info_list_cards (internal_id, heading, sub_heading) VALUES ($1, $2, $3) RETURNING *`,
            [
              "portfolio-characteristics",
              "Portfolio Characteristics",
              "Data as of " +
                (date
                  ? date.toLocaleDateString("en-AU", {
                      day: "numeric",
                      month: "short",
                      year: "numeric",
                    })
                  : new Date().toLocaleDateString("en-AU", {
                      day: "numeric",
                      month: "short",
                      year: "numeric",
                    })),
              [],
            ]
          )
        ).rows[0];

        // add the info card to the fund overview
        await db.query(
          `INSERT INTO components_section_fund_overviews_cmps (entity_id, component_type, field, cmp_id, order) VALUES ($1, $2, $3, $4, $5)`,
          [
            fundOverview.id,
            "component.info-list-card",
            "otherInfoList",
            infoCard.id,
            0,
          ]
        );

        row.infocard = infoCard;
        row.infocard.info_list = [];
        row.fundoverview = fundOverview;
      } else {
        // update the info card
        await db.query(
          `UPDATE components_component_info_list_cards SET sub_heading = $1 WHERE id = $2`,
          [
            "Data as of " +
              (date
                ? date.toLocaleDateString("en-AU", {
                    day: "numeric",
                    month: "short",
                    year: "numeric",
                  })
                : new Date().toLocaleDateString("en-AU", {
                    day: "numeric",
                    month: "short",
                    year: "numeric",
                  })),
            row.infocard.id,
          ]
        );
      }

      // for each info list item, update the text value with the metric
      const infoItemsToUpdate = (row.infocard.info_list || []).filter((x) =>
        Object.keys(metrics).includes(x.label)
      );
      for (const item of infoItemsToUpdate) {
        item.textValue = metrics[item.label].toString();
      }

      // update the info list items
      if (infoItemsToUpdate.length > 0) {
        const values = infoItemsToUpdate
          .map((item, index) => `($${index * 2 + 1}, $${index * 2 + 2})`)
          .join(", ");

        const params = infoItemsToUpdate.flatMap((item) => [
          item.textValue,
          item.id,
        ]);

        await db.query(
          `
          UPDATE components_component_info_list_items 
          SET text_value = v.text_value
          FROM (VALUES ${values}) AS v(text_value, id)
          WHERE components_component_info_list_items.id = v.id::integer
        `,
          params
        );

        const orderParams = infoItemsToUpdate.flatMap((item) => [
          Object.keys(metrics).findIndex((y) => y === item.label) + 1,
          item.id,
        ]);

        await db.query(
          `UPDATE components_component_info_list_cards_cmps SET "order" = v."order"
          FROM (VALUES ${values}) AS v("order", id)
          WHERE components_component_info_list_cards_cmps.cmp_id = v.id::integer
          `,
          orderParams
        );
      }

      // remove the info list items that are no longer in the metrics
      const infoItemsToRemove = (row.infocard.info_list || []).filter(
        (x) =>
          !Object.keys(metrics).includes(x.label) &&
          x.label.toLowerCase() !== "date"
      );
      if (infoItemsToRemove.length > 0) {
        const deleteIds = infoItemsToRemove.map((x) => x.id);
        const placeholders = deleteIds
          .map((_, index) => `$${index + 1}`)
          .join(", ");
        await db.query(
          `DELETE FROM components_component_info_list_items WHERE id IN (${placeholders})`,
          deleteIds
        );
      }

      const infoItemsToAdd = Object.keys(metrics).filter(
        (x) =>
          !(row.infocard.info_list || []).find((y) => y.label === x) &&
          x.toLowerCase() !== "date"
      );

      // add the info list items that are new
      if (infoItemsToAdd.length > 0) {
        // Insert new info items using VALUES clause
        const infoItemValues = infoItemsToAdd
          .map(
            (item, index) =>
              `($${index * 4 + 1}, $${index * 4 + 2}, $${index * 4 + 3}, $${
                index * 4 + 4
              })`
          )
          .join(", ");

        const infoItemParams = infoItemsToAdd.flatMap((x) => [
          x,
          "Text",
          metrics[x].toString(),
          x.toLowerCase().replace(" ", "-"),
        ]);

        const newInfoItems = (
          await db.query(
            `INSERT INTO components_component_info_list_items (label, value_type, text_value, internal_id) 
           VALUES ${infoItemValues} RETURNING id`,
            infoItemParams
          )
        ).rows;

        // add the info list items to the info card using VALUES clause
        const linkValues = newInfoItems
          .map(
            (item, index) =>
              `($${index * 5 + 1}, $${index * 5 + 2}, $${index * 5 + 3}, $${
                index * 5 + 4
              }, $${index * 5 + 5})`
          )
          .join(", ");

        const linkParams = newInfoItems.flatMap((item, index) => [
          row.infocard.id,
          "component.info-list-item",
          "infoList",
          item.id,
          Object.keys(metrics).findIndex((y) => y === item.label) + 1,
        ]);

        await db.query(
          `INSERT INTO components_component_info_list_cards_cmps (entity_id, component_type, field, cmp_id, "order") 
           VALUES ${linkValues}`,
          linkParams
        );
      }

      await db.query(`UPDATE products SET updated_at = $1 WHERE id = $2`, [
        new Date(),
        row.product_id,
      ]);
    }

    await db.query(
      `UPDATE daily_imports SET processed = true, updated_at = $1 WHERE document_id = $2`,
      [new Date(), doc.document_id]
    );

    console.log(`Successfully processed metrics for ${ticker}`);
  } catch (e) {
    console.error("Error in processMetrics:", e);
    await db.query(
      `UPDATE daily_imports SET processed = false, notes = $1, updated_at = $2 WHERE document_id = $3`,
      [e.toString(), new Date(), doc.document_id]
    );
  }
};

/**
 * Metrics Lambda handler function
 * Establishes database connection and processes metrics data
 */
exports.handler = async (event) => {
  const pool = getDbPool();
  let client;

  try {
    client = await pool.connect();
    await client.query("SELECT 1");
    console.log("Database connection successful");
    const db = createDbConnection(client);
    await readFilesFromS3(METRICS_FOLDER_PATH, db, processMetrics);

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
      client.release();
    }
  }
};
