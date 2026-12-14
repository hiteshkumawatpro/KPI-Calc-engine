SELECT
    p.MachineNo AS Machine,
    'Green Tyre (Builder)' AS Component,
    p.ItemCode AS ItemCode,
    CAST(p.dtandTime AS DATE) AS "Date",
    YEAR(p.dtandTime) AS "Year",
    MONTH(p.dtandTime) AS "Month",
    COUNT(*) AS Total_Production
FROM MESInterface.TBMStage2.O_Production AS p
WHERE p.dtandTime >= :period_start
  AND p.dtandTime < :period_end
GROUP BY
    p.MachineNo,
    p.ItemCode,
    CAST(p.dtandTime AS DATE),
    YEAR(p.dtandTime),
    MONTH(p.dtandTime);