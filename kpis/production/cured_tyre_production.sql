-- Cured Tyre production, including tyre-size and overall product breakdowns.
WITH
base AS (
    SELECT wc.name AS machine_no,
           rm.name AS item_code,
           CASE WHEN TRIM(CAST(rm.description AS VARCHAR(100))) LIKE '12%' THEN 'LCV'
                WHEN TRIM(CAST(rm.description AS VARCHAR(100))) LIKE '13%' THEN 'Passenger Radial'
                ELSE 'Unknown' END AS product_type_size,
           wc.description AS sub_section,
           p.gtbarCode AS barcode
    FROM SMARTMESBTP.dbo.curingpcr AS p
    INNER JOIN SMARTMESBTP.dbo.wcMaster AS wc ON wc.iD = p.wcID
    LEFT  JOIN SMARTMESBTP.dbo.recipeMaster AS rm ON rm.iD = p.recipeID
    WHERE p.dtandTime >= :period_start AND p.dtandTime < :period_end
      AND COALESCE(p.userid, 0) <> 2586   /* manual re-barcode of a damaged barcode is not production (plant confirmed 15-Dec-2026) */
),
labelled AS (
    SELECT machine_no, item_code, sub_section, barcode, product_type_size AS product_type
    FROM base
    UNION ALL
    SELECT machine_no, item_code, sub_section, barcode, 'Cured Tyre' AS product_type
    FROM base
)
SELECT
    CASE WHEN GROUPING(machine_no) = 0 AND GROUPING(item_code) = 0 THEN 'Production_m_sku'
         WHEN GROUPING(machine_no) = 0 THEN 'Production_m'
         WHEN GROUPING(item_code)  = 0 THEN 'Production_sku'
         WHEN GROUPING(product_type) = 1 THEN 'Production_s'
         ELSE 'Production / Production_product' END AS kpi_name,
    CONCAT('SHIFT ', REPLACE(CAST(:period_shift AS VARCHAR), 'Shift ', '')) AS granularity,
    CAST(:period_label_date AS DATE) AS "date",
    'BANMORE' AS plant,
    'Curing' AS section,
    sub_section,
    machine_no AS machine,
    product_type,
    item_code AS itemcode,
    'NOS' AS unit_of_measurement,
    COUNT(DISTINCT barcode) AS actual_value,
    COUNT(*) AS source_rows
FROM labelled
GROUP BY GROUPING SETS (
    (product_type),
    (product_type, machine_no),
    (product_type, item_code),
    (product_type, machine_no, item_code),
    (sub_section)                                 /* Production_s */)
HAVING NOT (GROUPING(product_type) = 1 AND GROUPING(sub_section) = 1)
ORDER BY kpi_name, product_type, machine_no, item_code;
