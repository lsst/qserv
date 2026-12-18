-- Based on 1002. Area restrictor on a chunked table, joined to an unpartitioned
-- table that is listed first. Source is partitioned, so this is admissible.
-- pragma sortresult
SELECT f.filterName, COUNT(*) AS n
FROM Filter f JOIN Source s ON s.filterId = f.filterId
WHERE raObject BETWEEN 0.1 AND 4  -- noQserv
AND declObject BETWEEN -6 AND 6 -- noQserv
-- withQserv WHERE qserv_areaspec_box(0.1, -6, 4, 6)
GROUP BY f.filterName
