const {
  getDbPool,
  createMockStrapi,
  getDateFromFileName,
  parseAsDate,
  safeParseFloat,
  processFolder,
  s3Client,
} = require("./shared");

// S3 folder path for performance data
const PERFORMANCE_FOLDER_PATH = "gxaustralia/inbound/performance/";

/**
 * Processes fund performance data across multiple time periods
 * Handles performance metrics with tracking error and total return data
 *
 * @param {Array} records - Records from CSV
 * @param {Object} doc - Daily import document record
 * @param {String} uploadedFile - Uploaded file URL (not used for performance)
 * @param {Object} strapi - Mock Strapi instance
 */
const processPerformance = async (records, doc, uploadedFile, strapi) => {
  try {
    for (const record of records) {
      if (!record.fundid) continue;

      const product = await strapi.documents("api::product.product").findFirst({
        filters: { ticker: { $eqi: record.fundid } },
      });

      if (!product) continue;

      const performanceData = {
        as_of_date: parseAsDate(record["as_of_date"]),
        one_month: safeParseFloat(record["1mo"]),
        three_month: safeParseFloat(record["3mo"]),
        ytd: safeParseFloat(record["ytd"]),
        one_year: safeParseFloat(record["1yr"]),
        three_year: safeParseFloat(record["3yr"]),
        five_year: safeParseFloat(record["5yr"]),
        ten_year: safeParseFloat(record["10yr"]),
        inception: safeParseFloat(record["inception"]),
        one_month_in: safeParseFloat(record["1mo_in"]),
        three_month_in: safeParseFloat(record["3mo_in"]),
        ytd_in: safeParseFloat(record["ytd_in"]),
        one_year_in: safeParseFloat(record["1yr_in"]),
        three_year_in: safeParseFloat(record["3yr_in"]),
        five_year_in: safeParseFloat(record["5yr_in"]),
        ten_year_in: safeParseFloat(record["10yr_in"]),
        inception_in: safeParseFloat(record["inception_in"]),
        one_month_te: safeParseFloat(record["1mo_te"]),
        three_month_te: safeParseFloat(record["3mo_te"]),
        ytd_te: safeParseFloat(record["ytd_te"]),
        one_year_te: safeParseFloat(record["1yr_te"]),
        three_year_te: safeParseFloat(record["3yr_te"]),
        five_year_te: safeParseFloat(record["5yr_te"]),
        ten_year_te: safeParseFloat(record["10yr_te"]),
        inception_te: safeParseFloat(record["inception_te"]),
        one_month_td: safeParseFloat(record["1mo_td"]),
        three_month_td: safeParseFloat(record["3mo_td"]),
        ytd_td: safeParseFloat(record["ytd_td"]),
        one_year_td: safeParseFloat(record["1yr_td"]),
        three_year_td: safeParseFloat(record["3yr_td"]),
        five_year_td: safeParseFloat(record["5yr_td"]),
        ten_year_td: safeParseFloat(record["10yr_td"]),
        inception_td: safeParseFloat(record["inception_td"]),
      };

      // Check if performance record already exists
      const existingPerformance = await strapi.client.query(
        `SELECT pp.* FROM product_performances pp
         JOIN product_performances_product_lnk pppl ON pp.id = pppl.product_performance_id
         WHERE pppl.product_id = $1 AND pp.as_of_date = $2`,
        [product.id, parseAsDate(record["as_of_date"])]
      );

      if (existingPerformance.rows.length > 0) {
        // Update existing performance
        const performanceId = existingPerformance.rows[0].id;
        const columns = Object.keys(performanceData);
        const values = Object.values(performanceData);
        const setClause = columns
          .map((col, idx) => `${col} = $${idx + 2}`)
          .join(", ");

        await strapi.client.query(
          `UPDATE product_performances SET ${setClause}, updated_at = NOW() WHERE id = $1`,
          [performanceId, ...values]
        );
      } else {
        // Create new performance record
        const documentId = strapi.componentManager.generateUuid();
        const columns = Object.keys(performanceData);
        const values = Object.values(performanceData);
        const placeholders = columns.map((_, idx) => `$${idx + 2}`).join(", ");

        const insertResult = await strapi.client.query(
          `INSERT INTO product_performances (document_id, ${columns.join(
            ", "
          )}, created_at, updated_at) 
           VALUES ($1, ${placeholders}, NOW(), NOW()) RETURNING id`,
          [documentId, ...values]
        );

        const performanceId = insertResult.rows[0].id;

        // Create linking record
        await strapi.client.query(
          `INSERT INTO product_performances_product_lnk (product_performance_id, product_id) VALUES ($1, $2)`,
          [performanceId, product.id]
        );
      }
    }

    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { processed: true },
    });
  } catch (e) {
    console.error("Error in processPerformance:", e);
    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { notes: e.toString(), processed: false },
    });
  }
};

/**
 * Custom readFilesFromS3 function specifically for performance
 */
const readPerformanceFromS3 = async (strapi) => {
  // Create a custom processFolder wrapper that uses our performance processor
  const performanceProcessFolder = async (
    folder,
    allContents,
    type,
    strapi
  ) => {
    await processFolder(folder, allContents, type, strapi, processPerformance);
  };

  const prefix = PERFORMANCE_FOLDER_PATH;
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
    await performanceProcessFolder(
      secondLatestFolder,
      allContents,
      type,
      strapi
    );
  }

  if (latestFolder) {
    console.log("Processing latest folder:", latestFolder);
    await performanceProcessFolder(latestFolder, allContents, type, strapi);
  }
};

/**
 * Performance Lambda handler function
 * Establishes database connection and processes performance data
 */
exports.handler = async (event) => {
  const pool = getDbPool();
  let client;

  try {
    client = await pool.connect();
    await client.query("SELECT 1");
    console.log("Database connection successful");

    const strapi = createMockStrapi(client);
    await readPerformanceFromS3(strapi);

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Performance data import completed successfully",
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
