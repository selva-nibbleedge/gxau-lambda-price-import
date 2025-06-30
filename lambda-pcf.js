const {
  getDbPool,
  createMockStrapi,
  getDateFromFileName,
  safeParseFloat,
  safeParseInt,
  processFolder,
  s3Client,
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
 * @param {Object} strapi - Mock Strapi instance
 */
const processPcf = async (records, doc, uploadedFile, strapi) => {
  try {
    const ticker = doc.file.split("/")[4].split("_")[1];
    if (!ticker) {
      throw new Error("Unable to extract ticker from file name");
    }

    const product = await strapi.documents("api::product.product").findFirst({
      filters: { ticker: { $eqi: ticker } },
      ...(ticker.toLowerCase() === "ebtc" || ticker.toLowerCase() === "eeth"
        ? {
            populate: {
              fundOverview: {
                populate: {
                  fundInfo: { populate: { otherInfoList: { populate: "*" } } },
                  fundNav: { populate: { otherInfoList: { populate: "*" } } },
                  fundDistribution: {
                    populate: { otherInfoList: { populate: "*" } },
                  },
                  otherInfoList: {
                    populate: { infoList: { populate: "*" } },
                  },
                },
              },
            },
          }
        : {}),
    });

    if (!product) {
      throw new Error("No product found");
    }

    if (doc.file.endsWith(".csv")) {
      // Convert records to PCF data format and perform bulk upsert
      const pcfDataArray = records.map((record) => ({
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
      }));

      // Complex bulk upsert query with linking tables
      const query = `
        WITH existing_pcfs AS (
          SELECT pp.id, pp.date, pp.name
          FROM product_pcfs pp
          JOIN product_pcfs_product_lnk ppl ON pp.id = ppl.product_pcf_id
          WHERE ppl.product_id = ${product.id}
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
          FROM jsonb_to_recordset('${JSON.stringify(pcfDataArray).replace(
            /'/g,
            "''"
          )}') AS x(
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
            num_contracts_amount float
          )
          WHERE NOT EXISTS (
            SELECT 1 FROM existing_pcfs ep 
            WHERE ep.date = x.date AND ep.name = x.name
          )
          RETURNING id, date, name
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
          FROM jsonb_to_recordset('${JSON.stringify(pcfDataArray).replace(
            /'/g,
            "''"
          )}') AS x(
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
            num_contracts_amount float
          )
          WHERE pp.id IN (SELECT id FROM existing_pcfs)
            AND pp.date = x.date 
            AND pp.name = x.name
          RETURNING id
        )
        INSERT INTO product_pcfs_product_lnk (product_pcf_id, product_id)
        SELECT id, ${product.id}
        FROM (
          SELECT id FROM inserted_pcfs
          UNION
          SELECT id FROM updated_pcfs
        ) combined_pcfs
        ON CONFLICT (product_pcf_id, product_id) DO NOTHING
      `;

      await strapi.db.connection.raw(query);

      // Add note about bulk upsert completion
      await strapi.documents("api::daily-import.daily-import").update({
        documentId: doc.documentId,
        data: { notes: `Bulk upsert of ${records.length} records completed` },
      });
    } else {
      // Handle crypto coin entitlements for EBTC/EETH
      if (ticker.toLowerCase() === "ebtc" || ticker.toLowerCase() === "eeth") {
        const coin = product.fundOverview?.otherInfoList?.find(
          (x) =>
            x.internalId === "coin-entitlement" ||
            x.heading === "Coin Entitlement"
        );

        const newInfoCard = !coin
          ? {
              __component: "component.info-list-card",
              internalId: "coin-entitlement",
              heading: "Coin Entitlement",
              infoList: [],
            }
          : Object.assign({ __component: "component.info-list-card" }, coin);

        if (ticker.toLowerCase() === "ebtc") {
          const record = records.find((x) => Object.values(x).includes("BTC"));
          newInfoCard.infoList = [
            {
              __component: "component.info-list-item",
              label: "BTC",
              valueType: "Text",
              textValue: safeParseFloat(record["__EMPTY_8"]).toFixed(8),
            },
            {
              __component: "component.info-list-item",
              label: "PCF",
              valueType: "Link",
              linkValue: {
                __component: "component.link",
                url: uploadedFile,
                label: "Download",
                type: "External",
              },
            },
          ];
        } else if (ticker.toLowerCase() === "eeth") {
          const record = records.find((x) => Object.values(x).includes("ETH"));
          newInfoCard.infoList = [
            {
              __component: "component.info-list-item",
              label: "ETH",
              valueType: "Text",
              textValue: safeParseFloat(record["__EMPTY_8"]).toFixed(8),
            },
            {
              __component: "component.info-list-item",
              label: "PCF",
              valueType: "Link",
              linkValue: {
                __component: "component.link",
                url: uploadedFile,
                label: "Download",
                type: "External",
              },
            },
          ];
        }

        if (newInfoCard.infoList.length > 0) {
          const updatedFundOverview = {
            __component: "section.fund-overview",
            ...(product.fundOverview || {}),
            otherInfoList: [
              ...(product.fundOverview?.otherInfoList || []).filter(
                (x) =>
                  x.internalId !== "coin-entitlement" &&
                  x.heading !== "Coin Entitlement"
              ),
              newInfoCard,
            ],
          };

          await strapi.documents("api::product.product").update({
            documentId: product.documentId,
            data: { fundOverview: updatedFundOverview, pcf: uploadedFile },
          });
        }
      }
    }

    await strapi.documents("api::product.product").update({
      documentId: product.documentId,
      data: { pcf: uploadedFile },
    });

    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { processed: true },
    });
  } catch (e) {
    console.error("Error in processPcf:", e);
    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { notes: e.toString(), processed: false },
    });
  }
};

/**
 * Custom readFilesFromS3 function specifically for PCF
 */
const readPcfFromS3 = async (strapi) => {
  // Create a custom processFolder wrapper that uses our PCF processor
  const pcfProcessFolder = async (folder, allContents, type, strapi) => {
    await processFolder(folder, allContents, type, strapi, processPcf);
  };

  const prefix = PCF_FOLDER_PATH;
  const type = prefix.split("/").length >= 3 ? prefix.split("/")[2] : null;
  if (!type) throw new Error(`Prefix is not valid: ${prefix}`);

  // S3 file listing with pagination
  const params = { Bucket: "globalx-sftp-data", Prefix: prefix };
  let allContents = [];
  let continuationToken = undefined;

  do {
    const data = await s3Client
      .listObjectsV2({
        ...params,
        ContinuationToken: continuationToken,
      })
      .promise();
    allContents.push(...(data.Contents || []));
    continuationToken = data.NextContinuationToken;
  } while (continuationToken);

  // Create or update file list record
  let listRecord = await strapi
    .documents("api::daily-import.daily-import")
    .findFirst({
      filters: {
        type: { $eq: type },
        date: {
          $gte: new Date(new Date().setHours(0, 0, 0, 0)),
          $lt: new Date(new Date().setHours(24, 0, 0, 0)),
        },
        file: { $eq: null },
      },
    });

  if (!listRecord) {
    listRecord = await strapi
      .documents("api::daily-import.daily-import")
      .create({
        data: {
          type: type,
          date: new Date(),
          notes: "File list",
          data: allContents
            .sort((a, b) => a.LastModified.getTime() - b.LastModified.getTime())
            .map((obj) => obj.Key)
            .filter(Boolean),
          processed: false,
        },
      });
  } else {
    listRecord = await strapi
      .documents("api::daily-import.daily-import")
      .update({
        documentId: listRecord.documentId,
        data: {
          date: new Date(),
          data: allContents
            .sort((a, b) => a.LastModified.getTime() - b.LastModified.getTime())
            .map((obj) => obj.Key)
            .filter(Boolean),
        },
      });
  }

  // Extract date-based sub-folders
  const subFolders = [
    ...new Set(
      allContents
        .sort((a, b) => a.LastModified.getTime() - b.LastModified.getTime())
        .map((obj) => {
          const parts = obj.Key.split("/");
          return parts.length > 4 ? parts.slice(0, 4).join("/") : null;
        })
        .filter(Boolean)
        .filter((x) => {
          const date = getDateFromFileName(x);
          return date instanceof Date && !isNaN(date.getTime());
        })
    ),
  ];

  // Process latest folders (current and previous day)
  const latestFolder = Array.from(subFolders).pop();
  const secondLatestFolder = Array.from(subFolders).slice(-2)[0];

  if (secondLatestFolder) {
    console.log("Processing second latest folder:", secondLatestFolder);
    await pcfProcessFolder(secondLatestFolder, allContents, type, strapi);
  }

  if (latestFolder) {
    console.log("Processing latest folder:", latestFolder);
    await pcfProcessFolder(latestFolder, allContents, type, strapi);
  }
};

/**
 * PCF Lambda handler function
 * Establishes database connection and processes PCF data
 */
exports.handler = async (event) => {
  const pool = getDbPool();
  let client;

  try {
    client = await pool.connect();
    await client.query("SELECT 1");
    console.log("Database connection successful");

    const strapi = createMockStrapi(client);
    await readPcfFromS3(strapi);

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
      client.release();
    }
  }
};
