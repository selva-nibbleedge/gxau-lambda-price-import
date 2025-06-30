const {
  getDbPool,
  createMockStrapi,
  getDateFromFileName,
  parseAsDate,
  safeParseFloat,
  processFolder,
  s3Client,
} = require("./shared");

// S3 folder path for distribution data
const DISTRIBUTION_FOLDER_PATH = "gxaustralia/inbound/distribution/";

/**
 * Processes distribution data and updates product distribution records
 * Handles distribution announcements, ex-dates, and payment information
 * Uses linking tables for product relationships
 *
 * @param {Array} records - Records from CSV
 * @param {Object} doc - Daily import document record
 * @param {Object} uploadedFile - Uploaded file URL (not used for distribution)
 * @param {Object} strapi - Mock Strapi instance
 */
const processDistribution = async (records, doc, uploadedFile, strapi) => {
  try {
    for (const record of records) {
      if (!record.fundid) continue;

      const product = await strapi.documents("api::product.product").findFirst({
        filters: { ticker: { $eqi: record.fundid } },
      });

      if (!product) continue;

      const distributionData = {
        announce_date: parseAsDate(record.announcedate),
        ex_date: parseAsDate(record.exdate),
        record_date: parseAsDate(record.recorddate),
        pay_date: parseAsDate(record.paydate),
        net_amount: safeParseFloat(record.netamount),
        franking_level: safeParseFloat(record.frankinglevel),
        type: record.type,
      };

      // Check if distribution record already exists
      const existingDistribution = await strapi.client.query(
        `SELECT pd.* FROM product_distributions pd
         JOIN product_distributions_product_lnk pdpl ON pd.id = pdpl.product_distribution_id
         WHERE pdpl.product_id = $1 AND pd.announce_date = $2`,
        [product.id, parseAsDate(record.announcedate)]
      );

      if (existingDistribution.rows.length > 0) {
        // Update existing distribution
        const distributionId = existingDistribution.rows[0].id;
        const columns = Object.keys(distributionData);
        const values = Object.values(distributionData);
        const setClause = columns
          .map((col, idx) => `${col} = $${idx + 2}`)
          .join(", ");

        await strapi.client.query(
          `UPDATE product_distributions SET ${setClause}, updated_at = NOW() WHERE id = $1`,
          [distributionId, ...values]
        );
      } else {
        // Create new distribution record
        const documentId = strapi.componentManager.generateUuid();
        const columns = Object.keys(distributionData);
        const values = Object.values(distributionData);
        const placeholders = columns.map((_, idx) => `$${idx + 2}`).join(", ");

        const insertResult = await strapi.client.query(
          `INSERT INTO product_distributions (document_id, ${columns.join(
            ", "
          )}, created_at, updated_at) 
           VALUES ($1, ${placeholders}, NOW(), NOW()) RETURNING id`,
          [documentId, ...values]
        );

        const distributionId = insertResult.rows[0].id;

        // Create linking record
        await strapi.client.query(
          `INSERT INTO product_distributions_product_lnk (product_distribution_id, product_id) VALUES ($1, $2)`,
          [distributionId, product.id]
        );
      }
    }

    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { processed: true },
    });
  } catch (e) {
    console.error("Error in processDistribution:", e);
    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { notes: e.toString(), processed: false },
    });
  }
};

/**
 * Custom readFilesFromS3 function specifically for distribution
 */
const readDistributionFromS3 = async (strapi) => {
  // Create a custom processFolder wrapper that uses our distribution processor
  const distributionProcessFolder = async (
    folder,
    allContents,
    type,
    strapi
  ) => {
    await processFolder(folder, allContents, type, strapi, processDistribution);
  };

  const prefix = DISTRIBUTION_FOLDER_PATH;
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
    await distributionProcessFolder(
      secondLatestFolder,
      allContents,
      type,
      strapi
    );
  }

  if (latestFolder) {
    console.log("Processing latest folder:", latestFolder);
    await distributionProcessFolder(latestFolder, allContents, type, strapi);
  }
};

/**
 * Distribution Lambda handler function
 * Establishes database connection and processes distribution data
 */
exports.handler = async (event) => {
  const pool = getDbPool();
  let client;

  try {
    client = await pool.connect();
    await client.query("SELECT 1");
    console.log("Database connection successful");

    const strapi = createMockStrapi(client);
    await readDistributionFromS3(strapi);

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Distribution data import completed successfully",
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
