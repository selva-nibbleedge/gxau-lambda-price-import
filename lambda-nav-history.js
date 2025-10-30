const { getDbPool, createDbConnection, readFilesFromS3 } = require("./shared");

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
  let transaction;
  try {
    await db.query("BEGIN");
    transaction = true;

    const ticker =
      doc.file.split("/").length >= 5
        ? doc.file.split("/")[4].split("_").length > 0
          ? doc.file.split("/")[4].split("_")[0].trim().toUpperCase()
          : null
        : null;

    if (!ticker) {
      throw new Error("Unable to extract ticker from file name");
    }

    let notes = "";
    let fundNav = (
      await db.query(
        `SELECT 
          p.id AS product_id,
          p.ticker,
          fund_nav.fundnav,
          fund_overview.fundoverview
        FROM products p

        -- Fund Nav object
        LEFT JOIN LATERAL (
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
          ) AS fundnav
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
        ) fund_nav ON TRUE

        -- Fund Overview object
        LEFT JOIN LATERAL (
          SELECT json_build_object(
            'id', csfo.id,
            'content', csfo.content
          ) AS fundoverview
          FROM products_cmps pc
          JOIN components_section_fund_overviews csfo ON pc.cmp_id = csfo.id
          WHERE pc.entity_id = p.id
            AND pc.component_type = 'section.fund-overview'
            AND pc.field = 'fundOverview'
          LIMIT 1
        ) fund_overview ON TRUE

        WHERE p.ticker = $1
        ORDER BY p.id;
        `,
        [ticker]
      )
    ).rows;

    if (fundNav.length === 0) {
      notes = "Product not found";
    }

    const missingFundOverviews = fundNav.filter((x) => !x.fundoverview);
    if (missingFundOverviews.length > 0) {
      const inserted = await db.query(
        `
          INSERT INTO components_section_fund_overviews (content)
          SELECT '' FROM generate_series(1, $1)
          RETURNING id
        `,
        [missingFundOverviews.length]
      );

      // Map back fundOverview to exposure records
      missingFundOverviews.forEach((row, i) => {
        row.fundoverview = inserted.rows[i];
      });

      // Batch insert into products_cmps
      await db.query(
        `
          INSERT INTO products_cmps (entity_id, component_type, field, cmp_id)
          SELECT * FROM UNNEST(
            $1::integer[], $2::text[], $3::text[], $4::integer[]
          )
        `,
        [
          missingFundOverviews.map((r) => r.product_id),
          missingFundOverviews.map(() => "section.fund-overview"),
          missingFundOverviews.map(() => "fundOverview"),
          inserted.rows.map((r) => r.id),
        ]
      );
    }

    const insertFundNavs = [];
    const updateFundNavs = [];

    for (const row of fundNav) {
      console.log("row", row);
      if (!row.fundnav) {
        insertFundNavs.push({
          heading: "Nav Information",
          show_date_subheading: true,
          show_nav: true,
          nav_label: "Nav/Unit (A$)",
          show_currency: true,
          currency_label: "Currency (NAV)",
          show_shares: true,
          shares_label: "Shares Outstanding",
          show_aum: true,
          aum_label: "Assets Under Management (A$)",
          show_nav_history: true,
          nav_history_label: "Nav History",
          show_i_nav: true,
          subheading: "",
          nav_history_link: uploadedFile,
          entityId: row.fundoverview.id,
        });
      } else {
        updateFundNavs.push({
          id: row.fundnav.id,
          nav_history_link: uploadedFile,
        });
      }
    }

    console.log("insertFundNavs", insertFundNavs);
    console.log("updateFundNavs", updateFundNavs);

    if (insertFundNavs.length > 0) {
      const insertedFundNavs = await db.query(
        `INSERT INTO components_component_fund_navs (heading, show_date_subheading, show_nav, nav_label, show_currency, currency_label, show_shares, shares_label, show_aum, aum_label, show_nav_history, nav_history_label, show_i_nav, subheading, nav_history_link)
        SELECT * FROM UNNEST($1::text[], $2::boolean[], $3::boolean[], $4::text[], $5::boolean[], $6::text[], $7::boolean[], $8::text[], $9::boolean[], $10::text[], $11::boolean[], $12::text[], $13::boolean[], $14::text[], $15::text[])
        RETURNING id
      `,
        [
          insertFundNavs.map((x) => x.heading),
          insertFundNavs.map((x) => x.show_date_subheading),
          insertFundNavs.map((x) => x.show_nav),
          insertFundNavs.map((x) => x.nav_label),
          insertFundNavs.map((x) => x.show_currency),
          insertFundNavs.map((x) => x.currency_label),
          insertFundNavs.map((x) => x.show_shares),
          insertFundNavs.map((x) => x.shares_label),
          insertFundNavs.map((x) => x.show_aum),
          insertFundNavs.map((x) => x.aum_label),
          insertFundNavs.map((x) => x.show_nav_history),
          insertFundNavs.map((x) => x.nav_history_label),
          insertFundNavs.map((x) => x.show_i_nav),
          insertFundNavs.map((x) => x.subheading),
          insertFundNavs.map((x) => x.nav_history_link),
        ]
      );

      // add the fund nav to the product
      await db.query(
        `INSERT INTO components_section_fund_overviews_cmps (entity_id, component_type, field, cmp_id)
        SELECT * FROM UNNEST($1::integer[], $2::text[], $3::text[], $4::integer[])`,
        [
          insertFundNavs.map((x) => x.entityId),
          insertFundNavs.map(() => "component.fund-nav"),
          insertFundNavs.map(() => "fundNav"),
          insertedFundNavs.rows.map((x) => x.id),
        ]
      );
    }

    if (updateFundNavs.length > 0) {
      await db.query(
        `UPDATE components_component_fund_navs SET nav_history_link = new_values.nav_history_link
        FROM (
          SELECT UNNEST($1::integer[]) AS id, UNNEST($2::text[]) AS nav_history_link
        ) AS new_values
        WHERE components_component_fund_navs.id = new_values.id
        `,
        [
          updateFundNavs.map((x) => x.id),
          updateFundNavs.map((x) => x.nav_history_link),
        ]
      );
    }

    await db.query(
      `UPDATE products SET updated_at = NOW() WHERE id = ANY($1::integer[])`,
      [fundNav.map((x) => x.product_id)]
    );

    await db.query("COMMIT");
    transaction = false;

    await db.query(
      `UPDATE daily_imports SET processed = true, notes = $1, updated_at = $2 WHERE document_id = $3`,
      [notes, new Date(), doc.document_id]
    );
  } catch (e) {
    console.error("Error in processNavHistory:", e);

    // Rollback transaction if it exists
    if (transaction) {
      try {
        await db.query("ROLLBACK");
      } catch (rollbackError) {
        console.error("Error rolling back transaction:", rollbackError);
      }
    }

    await db.query(
      `UPDATE daily_imports SET processed = false, notes = $1, updated_at = $2 WHERE document_id = $3`,
      [e.toString().substring(0, 1000), new Date(), doc.document_id] // Limit error message length
    );

    throw e; // Re-throw to ensure Lambda reports failure
  }
};

/**
 * NAV History Lambda handler function
 * Establishes database connection and processes NAV history data
 */
exports.handler = async (event) => {
  const pool = await getDbPool();
  let client;

  try {
    client = await pool.connect();
    await client.query("SELECT 1");
    console.log("Database connection successful");
    const db = createDbConnection(client);
    await readFilesFromS3(
      NAV_HISTORY_FOLDER_PATH,
      db,
      processNavHistory,
      event.syncId,
      event.isLast
    );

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
      try {
        client.release();
        console.log("Database connection released");
      } catch (releaseError) {
        console.error("Error releasing connection:", releaseError);
      }
    }
  }
};
