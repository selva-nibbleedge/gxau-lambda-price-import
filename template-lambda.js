const {
  getDbPool,
  createMockStrapi,
  getDateFromFileName,
  parseAsDate,
  safeParseFloat,
  safeParseInt,
  processFolder,
  s3Client,
} = require("./shared");

// S3 folder path - REPLACE WITH ACTUAL FOLDER PATH
const FOLDER_PATH = "gxaustralia/inbound/REPLACE_FOLDER_NAME/";

/**
 * REPLACE WITH ACTUAL PROCESSOR FUNCTION
 * Template processor function - customize based on data type
 *
 * @param {Array} records - Records from CSV/XLSX
 * @param {Object} doc - Daily import document record
 * @param {String} uploadedFile - Uploaded file URL (may be null)
 * @param {Object} strapi - Mock Strapi instance
 */
const processTemplate = async (records, doc, uploadedFile, strapi) => {
  try {
    // REPLACE WITH ACTUAL PROCESSING LOGIC

    // Example structure for processing records:
    for (const record of records) {
      // Extract relevant data from record
      // Update database records
      // Handle relationships if needed
    }

    // Mark the daily import as processed
    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { processed: true },
    });

    console.log(`Successfully processed ${records.length} records`);
  } catch (e) {
    console.error("Error in processTemplate:", e);
    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { notes: e.toString(), processed: false },
    });
  }
};

/**
 * Custom readFilesFromS3 function for this data type
 */
const readTemplateFromS3 = async (strapi) => {
  // Create a custom processFolder wrapper that uses our processor
  const templateProcessFolder = async (folder, allContents, type, strapi) => {
    await processFolder(folder, allContents, type, strapi, processTemplate);
  };

  const prefix = FOLDER_PATH;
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
    await templateProcessFolder(secondLatestFolder, allContents, type, strapi);
  }

  if (latestFolder) {
    console.log("Processing latest folder:", latestFolder);
    await templateProcessFolder(latestFolder, allContents, type, strapi);
  }
};

/**
 * Template Lambda handler function
 * Establishes database connection and processes template data
 */
exports.handler = async (event) => {
  const pool = getDbPool();
  let client;

  try {
    client = await pool.connect();
    await client.query("SELECT 1");
    console.log("Database connection successful");

    const strapi = createMockStrapi(client);
    await readTemplateFromS3(strapi);

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Template data import completed successfully", // REPLACE WITH ACTUAL MESSAGE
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
