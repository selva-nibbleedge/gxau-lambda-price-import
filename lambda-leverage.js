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
  try {
    const date = getDateFromFileName(doc.file);

    const leverageRecords = [];

    leverageRecords.push(
      ...records
        .filter((record) => record.fundid)
        .map((record) => ({
          ticker: record.fundid,
          exposure: record.exposure,
        }))
    );
    let notes = "";

    if (leverageRecords.length > 0) {
      // Find the exposure info card
      let exposure = (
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
                AND (ilc.heading = 'Exposure' OR ilc.internal_id = 'exposure')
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
          WHERE p.ticker IN (${leverageRecords
            .map((t) => `'${t.ticker}'`)
            .join(",")})
          ORDER BY p.id;`
        )
      ).rows;

      if (exposure.length < leverageRecords.length) {
        notes = `Product not found`;
      }

      for (const row of exposure) {
        console.log("row", row);
        const record = leverageRecords.find((r) => r.ticker === row.ticker);
        if (!row.infocard) {
          let fundOverview = row.fundoverview;
          console.log("fundOverview", fundOverview);
          if (!fundOverview) {
            console.log("Creating new fund overview");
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

          console.log("Creating new info card");
          const infoCard = (
            await db.query(
              `INSERT INTO components_component_info_list_cards (internal_id, heading, sub_heading) VALUES ($1, $2, $3) RETURNING *`,
              [
                "exposure",
                "Exposure",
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
              ]
            )
          ).rows[0];

          console.log("Adding info card to fund overview");
          await db.query(
            `INSERT INTO components_section_fund_overviews_cmps (entity_id, component_type, field, cmp_id) VALUES ($1, $2, $3, $4)`,
            [
              fundOverview.id,
              "component.info-list-card",
              "otherInfoList",
              infoCard.id,
            ]
          );

          row.infocard = infoCard;
          row.infocard.info_list = [];
          row.fundoverview = fundOverview;
        } else {
          console.log("Updating info card");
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

        // check if the info list item exists
        const infoItem = (row.infocard.info_list || []).find(
          (x) =>
            x.label === "Current Portfolio Exposure" ||
            x.internalId === "current-portfolio-exposure"
        );
        console.log("infoItem", infoItem);

        if (!infoItem) {
          // create a new info list item
          console.log("Creating new info list item");
          const newInfoItem = (
            await db.query(
              `INSERT INTO components_component_info_list_items (label, value_type, text_value, internal_id) VALUES ($1, $2, $3, $4) RETURNING *`,
              [
                "Current Portfolio Exposure",
                "Text",
                (parseFloat(record.exposure) * 100).toFixed(2) + "%",
                "current-portfolio-exposure",
              ]
            )
          ).rows[0];

          console.log("Adding info list item to info card");
          await db.query(
            `INSERT INTO components_component_info_list_cards_cmps (entity_id, component_type, field, cmp_id) VALUES ($1, $2, $3, $4)`,
            [
              row.infocard.id,
              "component.info-list-item",
              "infoList",
              newInfoItem.id,
            ]
          );

          row.infocard.info_list.push(newInfoItem);
        } else {
          // update the info list item with the new exposure
          console.log("Updating info list item with new exposure");
          infoItem.textValue =
            (parseFloat(record.exposure) * 100).toFixed(2) + "%";
          await db.query(
            `UPDATE components_component_info_list_items SET text_value = $1 WHERE id = $2`,
            [(parseFloat(record.exposure) * 100).toFixed(2) + "%", infoItem.id]
          );
        }

        await db.query(`UPDATE products SET updated_at = $1 WHERE id = $2`, [
          new Date(),
          row.product_id,
        ]);
      }
    }

    await db.query(
      `UPDATE daily_imports SET processed = true, notes = $1, updated_at = $2 WHERE document_id = $3`,
      [notes, new Date(), doc.document_id]
    );
  } catch (e) {
    console.error("Error in processLeverage:", e);
    await db.query(
      `UPDATE daily_imports SET processed = false, notes = $1, updated_at = $2 WHERE document_id = $3`,
      [e.toString(), new Date(), doc.document_id]
    );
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
    await readFilesFromS3(LEVERAGE_FOLDER_PATH, db, processLeverage);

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
      client.release();
    }
  }
};
