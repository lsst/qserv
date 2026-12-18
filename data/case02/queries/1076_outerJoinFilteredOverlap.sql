-- Check that a null-supplying table may need overlap when a spatial predicate
-- in the WHERE clause discards its NULL-extended rows.
-- pragma sortresult
SELECT c.objectId, a.objectId, b.objectId
FROM Object c, Object a LEFT JOIN Object b ON a.objectId = b.objectId
WHERE scisql_angSep(c.ra_PS, c.decl_PS, b.ra_PS, b.decl_PS) < 0.005
  AND scisql_s2PtInCircle(c.ra_PS, c.decl_PS, 1.4198, 3.26514, 0.0005) = 1;
