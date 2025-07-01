const {
  getDbPool,
  createDbConnection,
  readFilesFromS3,
  getDateFromFileName,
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
 * @param {Object} db - Database connection
 */
const processNavHistory = async (records, doc, uploadedFile, db) => {
  try {
    const ticker = doc.file.split("/")[4].split("_")[0];
    if (!ticker) {
      throw new Error("Unable to extract ticker from file name");
    }

    const product = (
      await db.query(`SELECT * FROM products WHERE LOWER(ticker) = LOWER($1)`, [
        ticker,
      ])
    ).rows[0];

    if (!product) {
      throw new Error("No product found");
    }

    let fundNav = (
      await db.query(
        `SELECT 
          p.id as product_id,
          p.ticker,
          (
            SELECT json_build_object(
              'id', cfn.id,
              'heading', cfn.heading,
              'show_date_subheading', cfn.show_date_subheading,
              'show_nav', cfn.show_nav,
              'nav_label', cfn.nav_label,
              'show_currency', cfn.show_currency,
              'currency_label', cfn.currency_label,
              'show_shares', cfn.show_shares,
              'shares_label', cfn.shares_label,
              'show_aum', cfn.show_aum,
              'aum_label', cfn.aum_label,
              'show_nav_history', cfn.show_nav_history,
              'nav_history_label', cfn.nav_history_label,
              'show_i_nav', cfn.show_i_nav,
              'subheading', cfn.subheading,
              'nav_history_link', cfn.nav_history_link
            )
            FROM products_cmps pc
            JOIN components_section_fund_overviews csfo ON pc.cmp_id = csfo.id
            JOIN components_section_fund_overviews_cmps csfoc ON csfo.id = csfoc.entity_id 
            JOIN components_component_fund_navs cfn ON csfoc.cmp_id = cfn.id
            WHERE pc.entity_id = p.id 
              AND pc.component_type = 'section.fund-overview' 
              AND pc.field = 'fundOverview'
              AND csfoc.component_type = 'component.fund-nav'
            ORDER BY csfoc.order
            LIMIT 1
          ) as fundNav,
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
          ) as fundOverview
        FROM products p
        WHERE p.document_id = $1
        ORDER BY p.id;`,
        [product.document_id]
      )
    ).rows;

    for (const row of fundNav) {
      console.log("row", row);
      if (!row.product_id) {
        throw new Error("No product_id found when searching for fund nav");
      }

      if (!row.fundNav || !row.fundNav.id) {
        let fundOverview = row.fundOverview;
        if (!fundOverview) {
          // create a new fund overview
          fundOverview = (
            await db.query(
              `INSERT INTO components_section_fund_overviews (content) VALUES ($1) RETURNING *`,
              [""]
            )
          ).rows[0];

          // add the fund overview to the product
          await db.query(
            `INSERT INTO products_cmps (entity_id, component_type, field, cmp_id) VALUES ($1, $2, $3, $4)`,
            [
              row.product_id,
              "section.fund-overview",
              "fundOverview",
              fundOverview.id,
            ]
          );
        }

        const fundNavSection = (
          await db.query(
            `INSERT INTO components_component_fund_navs 
            (heading, show_date_subheading, 
            show_nav, nav_label, show_currency, currency_label, 
            show_shares, shares_label, show_aum, aum_label, 
            show_nav_history, nav_history_label, show_i_nav,
            subheading, nav_history_link) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15) RETURNING *`,
            [
              "Nav Information",
              true,
              true,
              "Nav/Unit (A$)",
              true,
              "Currency (NAV)",
              true,
              "Shares Outstanding",
              true,
              "Assets Under Management (A$)",
              true,
              "Nav History",
              true,
              "",
              uploadedFile,
            ]
          )
        ).rows[0];

        await db.query(
          `INSERT INTO components_section_fund_overviews_cmps (entity_id, component_type, field, cmp_id) VALUES ($1, $2, $3, $4)`,
          [fundOverview.id, "component.fund-nav", "fundNav", fundNavSection.id]
        );

        row.fundNav = fundNavSection;
        row.fundOverview = fundOverview;
      } else {
        await db.query(
          `UPDATE components_component_fund_navs SET nav_history_link = $1 WHERE id = $2`,
          [uploadedFile, row.fundNav.id]
        );
      }
    }

    await db.query(
      `UPDATE daily_imports SET processed = true, updated_at = $1 WHERE document_id = $2`,
      [new Date(), doc.document_id]
    );
  } catch (e) {
    console.error("Error in processNavHistory:", e);
    await db.query(
      `UPDATE daily_imports SET processed = false, notes = $1, updated_at = $2 WHERE document_id = $3`,
      [e.toString(), new Date(), doc.document_id]
    );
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
    const db = createDbConnection(client);
    await readFilesFromS3(NAV_HISTORY_FOLDER_PATH, db, processNavHistory);

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Nav history data import completed successfully",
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
