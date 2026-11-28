-- Migration: the bus's JSON compatibility functions renamed for Postgres 17 (2026-11-12)
-- PostgreSQL only. Idempotent: safe to run any number of times, on 16 or 17.
--
-- Why: Postgres 17 made JSON_VALUE / JSON_QUERY SQL/JSON syntax. The bus created
-- functions named json_value(text, text) and json_query(text, text) for the shared
-- SQL; on 17 "CREATE FUNCTION json_value(" fails with SQLSTATE 42601 (syntax error
-- at or near "("), so the bus never started. The bus now creates
-- hive_json_value / hive_json_query in its own init and rewrites the shared SQL's
-- calls to them (hive/persistence/postgres.py, rename_json_functions).
--
-- APPLY ORDER:
--   1. deploy the bus build that carries hive_json_value (its init creates the
--      functions below on start; this file creates them too, so the order of
--      1 and 2 does not matter for them);
--   2. once EVERY bus process runs that build, run this file. Until then a
--      process still on the old code calls the old names, which this file drops.
--   The old names are harmless if left in place: on 17 an unquoted JSON_VALUE(
--   parses as the native construct and never resolves to them, and pg_dump /
--   pg_upgrade carry them quoted. Dropping them only removes dead objects.
--
-- The old names are QUOTED below: unquoted, the DROP itself is a syntax error on 17.
-- Run it in the bus's schema (the search_path the bus DSN selects).

CREATE OR REPLACE FUNCTION hive_json_value(doc text, path text) RETURNS text
LANGUAGE plpgsql IMMUTABLE AS $f$
BEGIN
  RETURN jsonb_path_query_first(doc::jsonb, path::jsonpath) #>> '{}';
EXCEPTION WHEN others THEN
  RETURN NULL;
END $f$;

CREATE OR REPLACE FUNCTION hive_json_query(doc text, path text) RETURNS text
LANGUAGE plpgsql IMMUTABLE AS $f$
BEGIN
  RETURN jsonb_path_query_first(doc::jsonb, path::jsonpath)::text;
EXCEPTION WHEN others THEN
  RETURN NULL;
END $f$;

DROP FUNCTION IF EXISTS "json_value"(text, text);
DROP FUNCTION IF EXISTS "json_query"(text, text);

-- Rollback (on 16 only; the old names cannot be created unquoted on 17):
--   re-run the previous bus build's init, which recreates json_value / json_query.
