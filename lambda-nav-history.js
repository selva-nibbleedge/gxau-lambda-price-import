const {
  getDbPool,
  createMockStrapi,
  getDateFromFileName,
  processFolder,
  s3Client,
} = require("./shared");

// S3 folder path for NAV history data
const NAV_HISTORY_FOLDER_PATH = "gxaustralia/inbound/nav/";

/**
 * Processes NAV history files
 * Updates fund NAV component with history file link
 *
 * @param {Array} records - Records from CSV
 * @param {Object} doc - Daily import document record
 * @param {String} uploadedFile - Uploaded file URL
 * @param {Object} strapi - Mock Strapi instance
 */
const processNavHistory = async (records, doc, uploadedFile, strapi) => {
  try {
    const ticker = doc.file.split("/")[4].split("_")[0];
    if (!ticker) {
      throw new Error("Unable to extract ticker from file name");
    }

    const product = await strapi.documents("api::product.product").findFirst({
      filters: { ticker: { $eqi: ticker } },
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
    });

    if (!product) {
      throw new Error("No product found");
    }

    const fundNav = product.fundOverview?.fundNav
      ? product.fundOverview.fundNav
      : { __component: "component.fund-nav" };

    fundNav.navHistoryLink = uploadedFile;

    const updatedFundOverview = {
      __component: "section.fund-overview",
      ...(product.fundOverview || {}),
      fundNav: fundNav,
    };

    await strapi.documents("api::product.product").update({
      documentId: product.documentId,
      data: { fundOverview: updatedFundOverview },
    });

    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { processed: true },
    });
  } catch (e) {
    console.error("Error in processNavHistory:", e);
    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { notes: e.toString(), processed: false },
    });
  }
};

/**
 * Custom readFilesFromS3 function specifically for NAV history
 */
const readNavHistoryFromS3 = async (strapi) => {
  // Create a custom processFolder wrapper that uses our NAV history processor
  const navProcessFolder = async (folder, allContents, type, strapi) => {
    // For NAV history data, we need to upload files to media and handle special PCF-like processing
    await processFolder(folder, allContents, type, strapi, processNavHistory);
  };

  const prefix = NAV_HISTORY_FOLDER_PATH;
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
    await navProcessFolder(secondLatestFolder, allContents, type, strapi);
  }

  if (latestFolder) {
    console.log("Processing latest folder:", latestFolder);
    await navProcessFolder(latestFolder, allContents, type, strapi);
  }
};

/**
 * NAV History Lambda handler function
 * Establishes database connection and processes NAV history data
 */
exports.handler = async (event) => {
  const pool = getDbPool();
  let client;

  try {
    client = await pool.connect();
    await client.query("SELECT 1");
    console.log("Database connection successful");

    const strapi = createMockStrapi(client);
    await readNavHistoryFromS3(strapi);

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "NAV history data import completed successfully",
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
