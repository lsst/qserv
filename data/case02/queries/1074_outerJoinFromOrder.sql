-- Ensure LEFT JOIN is not evaluated separately against the regular and
-- overlap tables, which could produce extra NULL rows
-- pragma sortresult
SELECT c.objectId, a.objectId, b.objectId
FROM Object c, Object a LEFT JOIN Object b ON a.objectId = b.objectId
WHERE scisql_angSep(c.ra_PS, c.decl_PS, a.ra_PS, a.decl_PS) < 0.005
  AND c.objectId >= 9000000000000001;
