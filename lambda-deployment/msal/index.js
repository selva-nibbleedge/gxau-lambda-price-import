const {
  getDbPool,
  createMockStrapi,
  getDateFromFileName,
  processFolder,
  s3Client,
} = require("./shared");

// S3 folder path for MSAL data
const MSAL_FOLDER_PATH = "gxaustralia/inbound/msal/";

/**
 * Processes metal products bar list files
 * Updates multiple metal products with latest bar list
 *
 * @param {Array} records - Records from CSV
 * @param {Object} doc - Daily import document record
 * @param {String} uploadedFile - Uploaded file URL
 * @param {Object} strapi - Mock Strapi instance
 */
const processMsal = async (records, doc, uploadedFile, strapi) => {
  try {
    const metalTickers = ["GOLD", "ETPMAG", "ETPMPD", "ETPMPM", "ETPMPT"];

    for (const ticker of metalTickers) {
      const product = await strapi.documents("api::product.product").findFirst({
        filters: { ticker: { $eqi: ticker } },
        populate: { documents: { populate: { files: { populate: "*" } } } },
      });

      if (!product) continue;

      const newDocuments = product.documents
        ? Object.assign(
            { __component: "component.fund-downloads" },
            product.documents
          )
        : {
            __component: "component.fund-downloads",
            showExpandButton: false,
            itemsBeforeExpand: 10,
            files: [],
          };

      const barListFile = newDocuments.files?.find(
        (x) => x.name === "Bar List"
      );

      if (!barListFile) {
        if (!newDocuments.files) newDocuments.files = [];
        newDocuments.files.push({
          __component: "component.file",
          name: "Bar List",
          date: new Date(),
          url: uploadedFile,
        });
      } else {
        barListFile.date = new Date();
        barListFile.url = uploadedFile;
      }

      await strapi.documents("api::product.product").update({
        documentId: product.documentId,
        data: { documents: newDocuments },
      });
    }

    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { processed: true },
    });
  } catch (e) {
    console.error("Error in processMsal:", e);
    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { notes: e.toString(), processed: false },
    });
  }
};

/**
 * Custom readFilesFromS3 function specifically for MSAL
 */
const readMsalFromS3 = async (strapi) => {
  // Create a custom processFolder wrapper that uses our MSAL processor
  const msalProcessFolder = async (folder, allContents, type, strapi) => {
    // For MSAL data, we need to upload files to media
    await processFolder(folder, allContents, type, strapi, processMsal);
  };

  const prefix = MSAL_FOLDER_PATH;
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
    await msalProcessFolder(secondLatestFolder, allContents, type, strapi);
  }

  if (latestFolder) {
    console.log("Processing latest folder:", latestFolder);
    await msalProcessFolder(latestFolder, allContents, type, strapi);
  }
};

/**
 * MSAL Lambda handler function
 * Establishes database connection and processes MSAL data
 */
exports.handler = async (event) => {
  const pool = getDbPool();
  let client;

  try {
    client = await pool.connect();
    await client.query("SELECT 1");
    console.log("Database connection successful");

    const strapi = createMockStrapi(client);
    await readMsalFromS3(strapi);

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "MSAL data import completed successfully",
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
