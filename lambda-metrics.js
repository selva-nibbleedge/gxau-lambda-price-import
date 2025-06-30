const {
  getDbPool,
  createMockStrapi,
  getDateFromFileName,
  processFolder,
  s3Client,
} = require("./shared");

// S3 folder path for metrics data
const METRICS_FOLDER_PATH = "gxaustralia/inbound/metrics/";

/**
 * Processes portfolio metrics data and updates product fund overview
 * Updates the "Portfolio Characteristics" info card with latest metrics
 *
 * @param {Array} records - Records from CSV (first record contains metrics)
 * @param {Object} doc - Daily import document record
 * @param {Object} uploadedFile - Uploaded file URL (not used for metrics)
 * @param {Object} strapi - Mock Strapi instance
 */
const processMetrics = async (records, doc, uploadedFile, strapi) => {
  try {
    const metrics = records[0]; // Metrics uses first record only
    if (!metrics) {
      throw new Error("No metrics found");
    }

    // Extract product ticker from file path
    // Path format: .../metrics/YYYYMMDD/TICKER_metrics.csv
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

    // Find the product with component population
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
      throw new Error(
        `No corresponding product was found for ticker: ${ticker}`
      );
    }

    // Find existing portfolio characteristics info card
    const portfolioCharacteristics = product.fundOverview?.otherInfoList?.find(
      (x) =>
        x.internalId === "portfolio-characteristics" ||
        x.heading === "Portfolio Characteristics"
    );

    // Create or update the info card
    const newInfoCard = !portfolioCharacteristics
      ? {
          __component: "component.info-list-card",
          internalId: "portfolio-characteristics",
          heading: "Portfolio Characteristics",
          infoList: [],
        }
      : Object.assign(
          { __component: "component.info-list-card" },
          portfolioCharacteristics
        );

    // Update the data date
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

    // Update existing metrics and remove obsolete ones
    if (newInfoCard.infoList) {
      for (const info of newInfoCard.infoList) {
        const metric = Object.keys(metrics).find((x) => x === info.label);
        if (metric) {
          info.textValue = metrics[metric].toString();
        }
      }
      // Remove metrics that no longer exist in the data
      newInfoCard.infoList = newInfoCard.infoList.filter(
        (info) =>
          Object.keys(metrics).includes(info.label) ||
          info.label.toLowerCase() === "date"
      );
    } else {
      newInfoCard.infoList = [];
    }

    // Add new metrics from the CSV
    for (const metric of Object.keys(metrics)) {
      const info = newInfoCard.infoList.find((x) => x.label === metric);
      if (!info && metric.toLowerCase() !== "date") {
        newInfoCard.infoList.push({
          __component: "component.info-list-item",
          label: metric,
          valueType: "Text",
          textValue: metrics[metric].toString(),
        });
      }
    }

    // Update the product's fund overview
    const updatedFundOverview = {
      __component: "section.fund-overview",
      ...(product.fundOverview || {}),
      otherInfoList: [
        ...(product.fundOverview?.otherInfoList || []).filter(
          (x) =>
            x.internalId !== "portfolio-characteristics" &&
            x.heading !== "Portfolio Characteristics"
        ),
        newInfoCard,
      ],
    };

    await strapi.documents("api::product.product").update({
      documentId: product.documentId,
      data: { fundOverview: updatedFundOverview },
    });

    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { processed: true },
    });

    console.log(`Successfully processed metrics for ${ticker}`);
  } catch (e) {
    console.error("Error in processMetrics:", e);
    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { notes: e.toString(), processed: false },
    });
  }
};

/**
 * Custom readFilesFromS3 function specifically for metrics
 */
const readMetricsFromS3 = async (strapi) => {
  // Create a custom processFolder wrapper that uses our metrics processor
  const metricsProcessFolder = async (folder, allContents, type, strapi) => {
    await processFolder(folder, allContents, type, strapi, processMetrics);
  };

  // Import and modify the readFilesFromS3 function
  const prefix = METRICS_FOLDER_PATH;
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
    await metricsProcessFolder(secondLatestFolder, allContents, type, strapi);
  }

  if (latestFolder) {
    console.log("Processing latest folder:", latestFolder);
    await metricsProcessFolder(latestFolder, allContents, type, strapi);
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

    const strapi = createMockStrapi(client);
    await readMetricsFromS3(strapi);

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
