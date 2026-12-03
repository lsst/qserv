-- Check that an area restrictor doesn't make the planner choose an unsafe
-- core table for an outer join (that would cause incorrect results).
-- pragma sortresult
SELECT c.objectId, a.objectId, b.objectId
FROM Object c, Object a LEFT JOIN Object b ON a.objectId = b.objectId
WHERE scisql_angSep(c.ra_PS, c.decl_PS, a.ra_PS, a.decl_PS) < 0.005
  AND scisql_s2PtInCircle(c.ra_PS, c.decl_PS, 1.4198, 3.26514, 0.0005) = 1;
