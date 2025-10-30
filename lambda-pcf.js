const {
  getDbPool,
  createDbConnection,
  readFilesFromS3,
  getDateFromFileName,
  safeParseFloat,
  safeParseInt,
  chunkArray,
} = require("./shared");

// S3 folder path for PCF data
const PCF_FOLDER_PATH = "gxaustralia/inbound/pcf/";

/**
 * Processes Portfolio Composition Files (PCF)
 * Handles complex bulk upsert operations and crypto coin entitlements
 *
 * @param {Array} records - Records from CSV/XLSX
 * @param {Object} doc - Daily import document record
 * @param {String} uploadedFile - Uploaded file URL
 * @param {Object} db - Database connection
 */
const processPcf = async (records, doc, uploadedFile, db) => {
  let transaction;
  try {
    await db.query("BEGIN");
    transaction = true;

    const ticker =
      doc.file.split("/").length >= 5
        ? doc.file.split("/")[4].split("_").length > 0
          ? doc.file.split("/")[4].split("_")[1].trim().toUpperCase()
          : null
        : null;

    if (!ticker) {
      throw new Error("Unable to extract ticker from file name");
    }

    if (doc.file.endsWith(".csv")) {
      // Filter records to only keep those with values in any field (excluding date and ticker)
      const filteredRecords = records.filter((record) => {
        const fieldsToCheck = [
          "Component Name",
          "ISIN",
          "SEDOL",
          "Bloomberg Ticker",
          "Number of Shares",
          "Local CCY",
          "Local CCY Price",
          "Market Value (Base CCY)",
          "Weight",
          "Sector",
          "Country",
          "Country/Region",
          "Issuer",
          "Number of Contracts",
          "Notional Value (Base CCY)",
          "Multiplier",
          "Security Type",
          "Number of Contracts/Amount",
        ];

        return fieldsToCheck.some((field) => {
          const value = record[field];
          return value !== null && value !== undefined && value !== "";
        });
      });

      // Convert filtered records to PCF data format and perform bulk upsert
      const pcfDataArray = filteredRecords.map((record) => ({
        date: getDateFromFileName(doc.file),
        name: record["Component Name"],
        isin: record["ISIN"],
        sedol: record["SEDOL"] || null,
        bloomberg_ticker: record["Bloomberg Ticker"] || null,
        num_shares: safeParseFloat(record["Number of Shares"]),
        local_ccy: record["Local CCY"] || null,
        local_ccy_price: safeParseFloat(record["Local CCY Price"]),
        market_value_base_ccy: safeParseInt(record["Market Value (Base CCY)"]),
        weight: safeParseFloat(record["Weight"]),
        sector: record["Sector"] || null,
        country_region: record["Country"] || record["Country/Region"] || null,
        issuer: record["Issuer"] || null,
        num_contracts: safeParseInt(record["Number of Contracts"]),
        notional_value_base_ccy: safeParseFloat(
          record["Notional Value (Base CCY)"]
        ),
        multiplier: safeParseInt(record["Multiplier"]),
        security_type: record["Security Type"] || null,
        num_contracts_amount: safeParseFloat(
          record["Number of Contracts/Amount"]
        ),
        ticker: ticker,
      }));

      console.log(
        "Filtered records count:",
        filteredRecords.length,
        "from original:",
        records.length
      );
      console.log("pcfDataArray top 3", pcfDataArray.slice(0, 3));
      // Complex bulk upsert query with linking tables
      const query = `
          WITH existing_pcfs AS (
            SELECT pp.id, pp.date, pp.name, pp.weight, p.ticker
            FROM product_pcfs pp
            JOIN product_pcfs_product_lnk ppl ON pp.id = ppl.product_pcf_id
            JOIN products p ON p.id = ppl.product_id
            WHERE p.ticker = $1 AND pp.created_at > NOW() - INTERVAL '7 days'
          ),
          pcf_input AS (
            SELECT *
            FROM jsonb_to_recordset($2::jsonb) AS x(
              date timestamp,
              name text,
              isin text,
              sedol text,
              bloomberg_ticker text,
              num_shares float,
              local_ccy text,
              local_ccy_price float,
              market_value_base_ccy integer,
              weight float,
              sector text,
              country_region text,
              issuer text,
              num_contracts integer,
              notional_value_base_ccy float,
              multiplier integer,
              security_type text,
              num_contracts_amount float,
              ticker text
            )
          ),
          inserted_pcfs AS (
            INSERT INTO product_pcfs (
              document_id, date, name, isin, sedol, bloomberg_ticker, num_shares, 
              local_ccy, local_ccy_price, market_value_base_ccy, weight, 
              sector, country_region, issuer, num_contracts, 
              notional_value_base_ccy, multiplier, security_type, 
              num_contracts_amount, created_at, updated_at
            )
            SELECT 
              gen_random_uuid(), x.date, x.name, x.isin, x.sedol, x.bloomberg_ticker, x.num_shares,
              x.local_ccy, x.local_ccy_price, x.market_value_base_ccy, x.weight,
              x.sector, x.country_region, x.issuer, x.num_contracts,
              x.notional_value_base_ccy, x.multiplier, x.security_type,
              x.num_contracts_amount, NOW(), NOW()
            FROM pcf_input x
            LEFT JOIN existing_pcfs ep ON ep.date = x.date AND ep.name = x.name AND ep.weight = x.weight AND ep.ticker = x.ticker
            WHERE ep.id IS NULL
            RETURNING id
          ),
          updated_pcfs AS (
            UPDATE product_pcfs pp
            SET
              isin = x.isin,
              sedol = x.sedol,
              bloomberg_ticker = x.bloomberg_ticker,
              num_shares = x.num_shares,
              local_ccy = x.local_ccy,
              local_ccy_price = x.local_ccy_price,
              market_value_base_ccy = x.market_value_base_ccy,
              weight = x.weight,
              sector = x.sector,
              country_region = x.country_region,
              issuer = x.issuer,
              num_contracts = x.num_contracts,
              notional_value_base_ccy = x.notional_value_base_ccy,
              multiplier = x.multiplier,
              security_type = x.security_type,
              num_contracts_amount = x.num_contracts_amount,
              updated_at = NOW()
            FROM pcf_input x
            JOIN existing_pcfs ep ON ep.date = x.date AND ep.name = x.name AND ep.weight = x.weight AND ep.ticker = x.ticker
            WHERE pp.id = ep.id
            RETURNING pp.id
          )
          INSERT INTO product_pcfs_product_lnk (product_pcf_id, product_id)
          SELECT combined_pcfs.id, p.id
          FROM (
            SELECT inserted_pcfs.id FROM inserted_pcfs
            UNION
            SELECT updated_pcfs.id FROM updated_pcfs
          ) combined_pcfs
          JOIN products p ON p.ticker = $1
          ON CONFLICT (product_pcf_id, product_id) DO NOTHING
        `;

      if (pcfDataArray.length > 500) {
        const chunks = chunkArray(pcfDataArray, 500);
        for (const chunk of chunks) {
          console.log("chunk", chunk.slice(0, 3));
          await db.query(query, [ticker.toUpperCase(), JSON.stringify(chunk)]);
        }
      } else {
        await db.query(query, [
          ticker.toUpperCase(),
          JSON.stringify(pcfDataArray),
        ]);
      }

      // Add note about bulk upsert completion
      await db.query(
        `UPDATE daily_imports SET notes = $1 WHERE document_id = $2`,
        [
          `Bulk upsert of ${filteredRecords.length} filtered records completed (from ${records.length} original)`,
          doc.document_id,
        ]
      );
    } else {
      // Handle crypto coin entitlements for EBTC/EETH
      if (ticker.toLowerCase() === "ebtc" || ticker.toLowerCase() === "eeth") {
        const coinEntitlement = (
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
                  AND (ilc.heading = 'Coin Entitlement' OR ilc.internal_id = 'coin-entitlement')
                LIMIT 1
              ) as infocard,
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
              ) as fundoverview
            FROM products p
            WHERE LOWER(p.ticker) = LOWER($1)
            ORDER BY p.id;`,
            [ticker]
          )
        ).rows;

        const missingFundOverview = coinEntitlement.filter(
          (x) => !x.fundoverview
        );
        if (missingFundOverview.length > 0) {
          const inserted = await db.query(
            `INSERT INTO components_section_fund_overviews (content)
            SELECT '' FROM generate_series(1, $1)
            RETURNING id
          `,
            [missingFundOverview.length]
          );

          // map the fund overview to the product
          missingFundOverview.forEach((row, i) => {
            row.fundoverview = inserted.rows[i];
          });

          // add the fund overview to the product
          await db.query(
            `INSERT INTO products_cmps (entity_id, component_type, field, cmp_id)
            SELECT * FROM UNNEST($1::integer[], $2::text[], $3::text[], $4::integer[])`,
            [
              missingFundOverview.map((x) => x.product_id),
              "section.fund-overview",
              "fundOverview",
              inserted.rows.map((x) => x.id),
            ]
          );
        }

        const missingInfoCard = coinEntitlement.filter((x) => !x.infocard);
        if (missingInfoCard.length > 0) {
          const inserted = await db.query(
            `INSERT INTO components_component_info_list_cards (internal_id, heading, sub_heading)
            SELECT 'coin-entitlement', 'Coin Entitlement', '' FROM generate_series(1, $1)
            RETURNING id
          `,
            [missingInfoCard.length]
          );

          // map the info card to the product
          missingInfoCard.forEach((row, i) => {
            row.infocard = inserted.rows[i];
            row.infocard.info_list = [];
          });

          // add the info card to the fund overview
          await db.query(
            `INSERT INTO components_section_fund_overviews_cmps (entity_id, component_type, field, cmp_id, "order")
            SELECT * FROM UNNEST($1::integer[], $2::text[], $3::text[], $4::integer[], $5::integer[])`,
            [
              missingInfoCard.map((x) => x.fundoverview.id),
              missingInfoCard.map(() => "component.info-list-card"),
              missingInfoCard.map(() => "otherInfoList"),
              inserted.rows.map((x) => x.id),
              missingInfoCard.map(() => 0),
            ]
          );
        }

        const insertItems = [];
        const updateItems = [];

        for (const row of coinEntitlement) {
          if (ticker.toLowerCase() === "ebtc") {
            const record = records.find((x) =>
              Object.values(x).includes("BTC")
            );
            if (record) {
              // update the info list item
              const infoItem = (row.infocard.info_list || []).find(
                (x) => x.label === "BTC"
              );
              if (infoItem) {
                infoItem.textValue = safeParseFloat(
                  record["__EMPTY_8"]
                ).toFixed(8);
                updateItems.push({
                  id: infoItem.id,
                  textValue: infoItem.textValue,
                });
              } else {
                insertItems.push({
                  label: "BTC",
                  value_type: "Text",
                  text_value: safeParseFloat(record["__EMPTY_8"]).toFixed(8),
                  internal_id: "btc",
                  entity_id: row.infocard.id,
                  order: row.infocard.info_list.length,
                });
              }

              // update the pcf
              let pcf = (row.infocard.info_list || []).find(
                (x) => x.label === "PCF"
              );
              if (pcf) {
                if (pcf.value_type !== "Link") {
                  await db.query(
                    `UPDATE components_component_info_list_items SET value_type = 'Link' WHERE id = $1`,
                    [pcf.id]
                  );
                }
              } else {
                pcf = (
                  await db.query(
                    `INSERT INTO components_component_info_list_items (label, value_type, internal_id) VALUES ($1, $2, $3) RETURNING *`,
                    ["PCF", "Link", "pcf"]
                  )
                ).rows[0];

                // add the pcf to the info list card
                await db.query(
                  `INSERT INTO components_component_info_list_cards_cmps (entity_id, component_type, field, cmp_id) VALUES ($1, $2, $3, $4)`,
                  [
                    row.infocard.id,
                    "component.info-list-item",
                    "infoList",
                    pcf.id,
                  ]
                );
              }
              if (pcf) {
                const existingLink = (
                  await db.query(
                    `SELECT * FROM components_component_info_list_items_cmps WHERE entity_id = $1 AND component_type = 'component.link' AND field = 'linkValue'`,
                    [pcf.id]
                  )
                ).rows[0];
                if (existingLink) {
                  await db.query(
                    `UPDATE components_component_links SET url = $1, label = $2, type = $3 WHERE id = $4`,
                    [uploadedFile, "Download", "External", existingLink.cmp_id]
                  );
                } else {
                  const link = (
                    await db.query(
                      `INSERT INTO components_component_links (url, label, type) VALUES ($1, $2, $3) RETURNING *`,
                      [uploadedFile, "Download", "External"]
                    )
                  ).rows[0];

                  // add the link to the info list item
                  await db.query(
                    `INSERT INTO components_component_info_list_items_cmps (entity_id, component_type, field, cmp_id) VALUES ($1, $2, $3, $4)`,
                    [pcf.id, "component.link", "linkValue", link.id]
                  );
                }
              } else {
                throw new Error("Failed to create pcf");
              }
            }
          } else if (ticker.toLowerCase() === "eeth") {
            const record = records.find((x) =>
              Object.values(x).includes("ETH")
            );
            if (record) {
              // update the info list item
              const infoItem = (row.infocard.info_list || []).find(
                (x) => x.label === "ETH"
              );
              if (infoItem) {
                infoItem.textValue = safeParseFloat(
                  record["__EMPTY_8"]
                ).toFixed(8);
                updateItems.push({
                  id: infoItem.id,
                  textValue: infoItem.textValue,
                });
              } else {
                insertItems.push({
                  label: "ETH",
                  value_type: "Text",
                  text_value: safeParseFloat(record["__EMPTY_8"]).toFixed(8),
                  internal_id: "eth",
                  entity_id: row.infocard.id,
                  order: row.infocard.info_list.length,
                });
              }

              // update the pcf
              let pcf = (row.infocard.info_list || []).find(
                (x) => x.label === "PCF"
              );
              if (pcf) {
                if (pcf.value_type !== "Link") {
                  await db.query(
                    `UPDATE components_component_info_list_items SET value_type = 'Link' WHERE id = $1`,
                    [pcf.id]
                  );
                }
              } else {
                pcf = (
                  await db.query(
                    `INSERT INTO components_component_info_list_items (label, value_type, internal_id) VALUES ($1, $2, $3) RETURNING *`,
                    ["PCF", "Link", "pcf"]
                  )
                ).rows[0];

                // add the pcf to the info list card
                await db.query(
                  `INSERT INTO components_component_info_list_cards_cmps (entity_id, component_type, field, cmp_id) VALUES ($1, $2, $3, $4)`,
                  [
                    row.infocard.id,
                    "component.info-list-item",
                    "infoList",
                    pcf.id,
                  ]
                );
              }
              if (pcf) {
                const existingLink = (
                  await db.query(
                    `SELECT * FROM components_component_info_list_items_cmps WHERE entity_id = $1 AND component_type = 'component.link' AND field = 'linkValue'`,
                    [pcf.id]
                  )
                ).rows[0];
                if (existingLink) {
                  await db.query(
                    `UPDATE components_component_links SET url = $1, label = $2, type = $3 WHERE id = $4`,
                    [uploadedFile, "Download", "External", existingLink.cmp_id]
                  );
                } else {
                  const link = (
                    await db.query(
                      `INSERT INTO components_component_links (url, label, type) VALUES ($1, $2, $3) RETURNING *`,
                      [uploadedFile, "Download", "External"]
                    )
                  ).rows[0];

                  // add the link to the info list item
                  await db.query(
                    `INSERT INTO components_component_info_list_items_cmps (entity_id, component_type, field, cmp_id) VALUES ($1, $2, $3, $4)`,
                    [pcf.id, "component.link", "linkValue", link.id]
                  );
                }
              } else {
                throw new Error("Failed to create pcf");
              }
            }
          }
        }

        if (insertItems.length > 0) {
          const inserted = await db.query(
            `INSERT INTO components_component_info_list_items (label, value_type, text_value)
            SELECT * FROM UNNEST($1::text[], $2::text[], $3::text[]) RETURNING *`,
            [
              insertItems.map((x) => x.label),
              insertItems.map(() => "Text"),
              insertItems.map((x) => x.text_value),
            ]
          );

          await db.query(
            `INSERT INTO components_component_info_list_cards_cmps (entity_id, component_type, field, cmp_id, "order")
            SELECT * FROM UNNEST($1::integer[], $2::text[], $3::text[], $4::integer[], $5::integer[])`,
            [
              insertItems.map((x) => x.entity_id),
              insertItems.map(() => "component.info-list-item"),
              insertItems.map(() => "infoList"),
              inserted.rows.map((x) => x.id),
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

        await db.query(
          `UPDATE daily_imports SET processed = true, updated_at = NOW() WHERE document_id = $1`,
          [doc.document_id]
        );
      }
    }

    await db.query(
      `UPDATE products SET updated_at = NOW(), pcf = $1 WHERE ticker = $2`,
      [uploadedFile, ticker]
    );

    await db.query("COMMIT");
    transaction = false;

    await db.query(
      `UPDATE daily_imports SET processed = true, updated_at = NOW() WHERE document_id = $1`,
      [doc.document_id]
    );
  } catch (e) {
    console.error("Error in processPcf:", e);

    // Rollback transaction if it exists
    if (transaction) {
      try {
        await db.query("ROLLBACK");
      } catch (rollbackError) {
        console.error("Error rolling back transaction:", rollbackError);
      }
    }

    await db.query(
      `UPDATE daily_imports SET processed = false, updated_at = NOW(), notes = $1 WHERE document_id = $2`,
      [e.toString().substring(0, 1000), doc.document_id]
    );

    throw e; // Re-throw to ensure Lambda reports failure
  }
};

/**
 * PCF Lambda handler function
 * Establishes database connection and processes PCF data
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
      PCF_FOLDER_PATH,
      db,
      processPcf,
      event.syncId,
      event.isLast
    );

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "PCF data import completed successfully",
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
