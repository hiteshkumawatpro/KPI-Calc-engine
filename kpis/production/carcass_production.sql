-- Shift production. The calculation engine supplies the production date and bounds.
WITH src AS (
    SELECT
        p.MachineNo AS machine_no,
        p.ItemCode AS item_code,
        p.ProductionID AS production_id
    FROM MESInterface.TBMStage1.O_Production AS p
    WHERE p.dtandTime >= :period_start AND p.dtandTime < :period_end
),
labelled AS (
    SELECT
        p.machine_no,
        p.item_code,
        p.production_id,
        'Carcass' AS product_type,
        'NOS' AS unit_of_measurement
    FROM src AS p
    WHERE LOWER(TRIM(p.machine_no)) NOT IN ('bj4stage1','bj5stage1','bj6stage1','bj7stage1','bj8stage1','bj9stage1','bj10stage1')
)
SELECT
    CASE WHEN GROUPING(machine_no) = 0 AND GROUPING(item_code) = 0 THEN 'Production_m_sku'
         WHEN GROUPING(machine_no) = 0 THEN 'Production_m'
         WHEN GROUPING(item_code)  = 0 THEN 'Production_sku'
         ELSE 'Production' END AS kpi_name,
    CONCAT('SHIFT ', REPLACE(CAST(:period_shift AS VARCHAR), 'Shift ', '')) AS granularity,
    CAST(:period_label_date AS DATE) AS "date",
    'BANMORE' AS plant,
    'TBM' AS section,
    CAST(NULL AS VARCHAR(50)) AS sub_section,
    machine_no AS machine,
    product_type,
    item_code AS itemcode,
    unit_of_measurement,
    COUNT(DISTINCT production_id) AS actual_value,
    COUNT(*) AS source_rows
FROM labelled
GROUP BY GROUPING SETS (
    (product_type, unit_of_measurement),
    (product_type, unit_of_measurement, machine_no),
    (product_type, unit_of_measurement, item_code),
    (product_type, unit_of_measurement, machine_no, item_code))
ORDER BY kpi_name, product_type, machine_no, item_code;
