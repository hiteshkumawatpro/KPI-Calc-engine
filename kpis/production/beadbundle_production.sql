-- Bead Bundle production for the shift supplied by the calculation engine.
WITH production AS (
    SELECT p.MachineNo AS machine_no, p.ItemCode AS item_code, p.TotalQuantity AS quantity
    FROM MESInterface.AllWell.O_Production AS p
    WHERE p.SyncTime >= :period_start AND p.SyncTime < :period_end
    UNION ALL
    SELECT p.MachineNo AS machine_no, p.ItemCode AS item_code, p.TotalQuantity AS quantity
    FROM MESInterface.OldWell.O_Production AS p
    WHERE p.SyncTime >= :period_start AND p.SyncTime < :period_end
    UNION ALL
    SELECT p.MachineNo AS machine_no, p.ItemCode AS item_code, p.TotalQuantity AS quantity
    FROM MESInterface.VIPOBeadWinding.O_Production AS p
    WHERE p.SyncTime >= :period_start AND p.SyncTime < :period_end
),
bom_keys AS (
    SELECT
        LOWER(REPLACE(REPLACE(TRIM(b.PLCBOMName), CHR(9), ''), ' ', '')) AS item_key,
        LOWER(REPLACE(REPLACE(TRIM(b.MaterialCode_O), CHR(9), ''), ' ', '')) AS material_key,
        CAST(b.Revision AS VARCHAR) AS revision
    FROM MESInterface.dbo.BOM AS b
    WHERE b.MaterialCode_O IS NOT NULL
),
item_keys AS (
    SELECT
        LOWER(REPLACE(REPLACE(TRIM(i.ItemCode), CHR(9), ''), ' ', '')) AS material_key,
        i.MCategoryID AS category_id,
        i.UOM_ID AS unit_id
    FROM SmartIIOTQA.dbo.tblItemMaster AS i
),
bead_bundle_items AS (
    SELECT DISTINCT b.item_key
    FROM bom_keys AS b
    JOIN item_keys AS i ON i.material_key = b.material_key
    JOIN SmartIIOTQA.dbo.tblMaterialCategoryMaster AS c ON c.ID = i.category_id
    WHERE LOWER(TRIM(c.MESName)) = 'bead bundle'
),
ranked_units AS (
    SELECT
        b.item_key,
        u.name AS uom_name,
        ROW_NUMBER() OVER (
            PARTITION BY b.item_key
            -- BOM revisions are ordered as text.
            ORDER BY b.revision DESC NULLS LAST, u.name ASC NULLS FIRST
        ) AS revision_rank
    FROM bom_keys AS b
    JOIN item_keys AS i ON i.material_key = b.material_key
    JOIN SmartIIOTQA.dbo.tblUnitMaster AS u ON u.id = i.unit_id
),
production_keys AS (
    SELECT
        p.machine_no,
        p.item_code,
        p.quantity,
        LOWER(REPLACE(REPLACE(TRIM(p.item_code), CHR(9), ''), ' ', '')) AS item_key
    FROM production AS p
),
labelled AS (
    SELECT p.machine_no, p.item_code, p.quantity, u.uom_name
    FROM production_keys AS p
    JOIN bead_bundle_items AS b ON b.item_key = p.item_key
    LEFT JOIN ranked_units AS u ON u.item_key = p.item_key AND u.revision_rank = 1
)
SELECT
    CASE
        WHEN GROUPING(machine_no) = 0 AND GROUPING(item_code) = 0 THEN 'Production_m_sku'
        WHEN GROUPING(machine_no) = 0 THEN 'Production_m'
        WHEN GROUPING(item_code) = 0 THEN 'Production_sku'
        ELSE 'Production'
    END AS kpi_name,
    CONCAT('SHIFT ', REPLACE(CAST(:period_shift AS VARCHAR), 'Shift ', '')) AS granularity,
    CAST(:period_label_date AS DATE) AS "date",
    'BANMORE' AS plant,
    'Stock' AS section,
    'Bead' AS sub_section,
    machine_no AS machine,
    'Bead Bundle' AS product_type,
    item_code AS itemcode,
    uom_name AS unit_of_measurement,
    SUM(quantity) AS actual_value,
    COUNT(*) AS source_rows
FROM labelled
GROUP BY GROUPING SETS (
    (uom_name),
    (uom_name, machine_no),
    (uom_name, item_code),
    (uom_name, machine_no, item_code)
)
ORDER BY kpi_name, machine_no, item_code, unit_of_measurement;
