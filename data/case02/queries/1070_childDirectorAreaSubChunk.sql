-- This query incorporates a variety of restrictors, but ultimately Source has
-- to be the core table here because it does not have overlap.
-- pragma sortresult
SELECT s.sourceId, o.objectId FROM Source s, Object o
WHERE scisql_angSep(s.raObject, s.declObject, o.ra_PS, o.decl_PS) < 0.005
  AND o.objectId = 9000000000000001
  AND scisql_s2PtInCircle(o.ra_PS, o.decl_PS, 1.4198, 3.26514, 0.0005) = 1;
