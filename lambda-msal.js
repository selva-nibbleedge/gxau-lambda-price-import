const { getDbPool, createDbConnection, readFilesFromS3 } = require("./shared");

// S3 folder path for MSAL data
const MSAL_FOLDER_PATH = "gxaustralia/inbound/msal/";

/**
 * Processes metal products bar list files
 * Updates multiple metal products with latest bar list
 *
 * @param {Array} records - Records from CSV
 * @param {Object} doc - Daily import document record
 * @param {String} uploadedFile - Uploaded file URL
 * @param {Object} db - Database connection
 */
const processMsal = async (records, doc, uploadedFile, db) => {
  try {
    const metalTickers = ["GOLD", "ETPMAG", "ETPMPD", "ETPMPM", "ETPMPT"];

    for (const ticker of metalTickers) {
      const fundDownloads = (
        await db.query(
          `SELECT
          p.id as product_id,
          p.ticker,
          (
            SELECT json_build_object(
              'id', ccfd.id,
            'show_expand_button', ccfd.show_expand_button,
            'items_before_expand', ccfd.items_before_expand,
              'files', COALESCE(
                (SELECT json_agg(
                  json_build_object(
                    'id', ccf.id,
                    'name', ccf.name,
                    'date', ccf.date,
                    'url', ccf.url
                  ) ORDER BY ccfdc.order
                )
                FROM components_component_fund_downloads_cmps ccfdc
                INNER JOIN components_component_files ccf ON ccfdc.cmp_id = ccf.id
                WHERE ccfdc.entity_id = ccfd.id
                  AND ccfdc.component_type = 'component.file'
                ), '[]'::json
              )
            )
            FROM products_cmps pc
            JOIN components_component_fund_downloads ccfd ON pc.cmp_id = ccfd.id
            WHERE pc.entity_id = p.id
              AND pc.component_type = 'component.fund-downloads'
              AND pc.field = 'documents'
            LIMIT 1
          ) as documents
          FROM products p
          WHERE p.ticker = $1
          ORDER BY p.id;`,
          [ticker]
        )
      ).rows[0];

      for (const fundDownload of fundDownloads) {
        console.log("fundDownload", fundDownload);
        let documents = fundDownload.documents;
        if (!documents) {
          // create a new fund download
          const newFundDownload = (
            await db.query(
              `INSERT INTO components_component_fund_downloads (show_expand_button, items_before_expand) VALUES ($1, $2) RETURNING *`,
              [false, 10]
            )
          ).rows[0];

          // add the fund download to the product
          await db.query(
            `INSERT INTO products_cmps (entity_id, component_type, field, cmp_id) VALUES ($1, $2, $3, $4)`,
            [
              fundDownload.product_id,
              "component.fund-downloads",
              "documents",
              newFundDownload.id,
            ]
          );
          documents = newFundDownload;
          documents.files = [];
        }

        const goldFile = (documents.files || []).find(
          (x) => x.name === "Bar List"
        );
        if (!goldFile) {
          // create a new file
          const newFile = (
            await db.query(
              `INSERT INTO components_component_files (name, date, url) VALUES ($1, $2, $3) RETURNING *`,
              ["Bar List", new Date(), uploadedFile]
            )
          ).rows[0];

          // add the file to the fund download
          await db.query(
            `INSERT INTO components_component_fund_downloads_cmps (entity_id, component_type, field, cmp_id) VALUES ($1, $2, $3, $4)`,
            [documents.id, "component.file", "files", newFile.id]
          );

          documents.files.push(newFile);
        } else {
          // update the file
          await db.query(
            `UPDATE components_component_files SET date = $1, url = $2 WHERE id = $3`,
            [new Date(), uploadedFile, goldFile.id]
          );
        }

        await db.query(`UPDATE products SET updated_at = $1 WHERE id = $2`, [
          new Date(),
          fundDownload.product_id,
        ]);
      }
    }

    await db.query(
      `UPDATE daily_imports SET processed = true, updated_at = $1 WHERE document_id = $2`,
      [new Date(), doc.document_id]
    );
  } catch (e) {
    console.error("Error in processMsal:", e);
    await db.query(
      `UPDATE daily_imports SET processed = false, updated_at = $1, notes = $2 WHERE document_id = $3`,
      [new Date(), e.toString(), doc.document_id]
    );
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
    const db = createDbConnection(client);
    await readFilesFromS3(MSAL_FOLDER_PATH, db, processMsal);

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
