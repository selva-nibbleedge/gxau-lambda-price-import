const {
  getDbPool,
  createMockStrapi,
  getDateFromFileName,
  processFolder,
  s3Client,
} = require("./shared");

// S3 folder path for leverage data
const LEVERAGE_FOLDER_PATH = "gxaustralia/inbound/leverage/";

/**
 * Processes portfolio leverage/exposure data
 * Updates the "Exposure" info card in fund overview
 *
 * @param {Array} records - Records from CSV
 * @param {Object} doc - Daily import document record
 * @param {String} uploadedFile - Uploaded file URL (not used for leverage)
 * @param {Object} strapi - Mock Strapi instance
 */
const processLeverage = async (records, doc, uploadedFile, strapi) => {
  try {
    const date = getDateFromFileName(doc.file);

    for (const record of records) {
      if (!record.fundid) continue;

      const product = await strapi.documents("api::product.product").findFirst({
        filters: { ticker: { $eqi: record.fundid } },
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

      if (!product) continue;

      const exposure = product.fundOverview?.otherInfoList?.find(
        (x) => x.internalId === "exposure" || x.heading === "Exposure"
      );

      const newInfoCard = !exposure
        ? {
            __component: "component.info-list-card",
            internalId: "exposure",
            heading: "Exposure",
            infoList: [],
          }
        : Object.assign({ __component: "component.info-list-card" }, exposure);

      newInfoCard.subHeading =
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
            }));

      const exposureInfoList = newInfoCard.infoList?.find(
        (x) =>
          x.label === "Current Portfolio Exposure" ||
          x.internalId === "current-portfolio-exposure"
      );

      if (exposureInfoList) {
        exposureInfoList.textValue =
          (parseFloat(record["exposure"]) * 100).toFixed(2) + "%";
      } else {
        if (!newInfoCard.infoList) newInfoCard.infoList = [];
        newInfoCard.infoList.push({
          __component: "component.info-list-item",
          label: "Current Portfolio Exposure",
          valueType: "Text",
          textValue: (parseFloat(record["exposure"]) * 100).toFixed(2) + "%",
        });
      }

      const updatedFundOverview = {
        __component: "section.fund-overview",
        ...(product.fundOverview || {}),
        otherInfoList: [
          ...(product.fundOverview?.otherInfoList || []).filter(
            (x) => x.internalId !== "exposure" && x.heading !== "Exposure"
          ),
          newInfoCard,
        ],
      };

      await strapi.documents("api::product.product").update({
        documentId: product.documentId,
        data: { fundOverview: updatedFundOverview },
      });
    }

    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { processed: true },
    });
  } catch (e) {
    console.error("Error in processLeverage:", e);
    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { notes: e.toString(), processed: false },
    });
  }
};

/**
 * Custom readFilesFromS3 function specifically for leverage
 */
const readLeverageFromS3 = async (strapi) => {
  // Create a custom processFolder wrapper that uses our leverage processor
  const leverageProcessFolder = async (folder, allContents, type, strapi) => {
    await processFolder(folder, allContents, type, strapi, processLeverage);
  };

  const prefix = LEVERAGE_FOLDER_PATH;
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
    await leverageProcessFolder(secondLatestFolder, allContents, type, strapi);
  }

  if (latestFolder) {
    console.log("Processing latest folder:", latestFolder);
    await leverageProcessFolder(latestFolder, allContents, type, strapi);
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

    const strapi = createMockStrapi(client);
    await readLeverageFromS3(strapi);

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
