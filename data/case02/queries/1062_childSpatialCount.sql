-- Same as 1061, but tests aggregation / COUNT(*)
SELECT COUNT(*) FROM Source s, Object o
WHERE scisql_angSep(s.raObject,s.declObject,o.ra_PS,o.decl_PS)<0.005;
