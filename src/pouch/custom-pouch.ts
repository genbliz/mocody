import PouchDB from "pouchdb-core";
import SqliteAdapter from "pouchdb-adapter-node-sqlite";
import HttpPouch from "pouchdb-adapter-http";
import mapreduce from "pouchdb-mapreduce";
import replication from "pouchdb-replication";
import pouchdbFind from "pouchdb-find";

const pouchdbFind01 = (pouchdbFind as any).default ?? pouchdbFind;
const sqliteAdapter01 = (SqliteAdapter as any).default ?? SqliteAdapter;
const mapreduce01 = (mapreduce as any).default ?? mapreduce;
const HttpPouch01 = (HttpPouch as any).default ?? HttpPouch;
const replication01 = (replication as any).default ?? replication;

PouchDB.plugin(sqliteAdapter01)
  //
  .plugin(HttpPouch01)
  .plugin(pouchdbFind01)
  .plugin(mapreduce01)
  .plugin(replication01);

// console.log("Registered adapters:", Object.keys((PouchDB as any).adapters));

export default PouchDB;
