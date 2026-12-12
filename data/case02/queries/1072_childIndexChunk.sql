-- Check that an index restrictor on the child's director key can properly
-- constrain dispatch.
-- pragma sortresult
SELECT s.sourceId, o.objectId FROM Source s, Object o
WHERE scisql_angSep(s.raObject, s.declObject, o.ra_PS, o.decl_PS) < 0.005
  AND s.objectId = 9000000000000004;
