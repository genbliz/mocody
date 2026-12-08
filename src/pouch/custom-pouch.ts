import PouchDB from "pouchdb-core";
import sqliteAdapter from "pouchdb-adapter-node-sqlite";
import pouchdbFind from "pouchdb-find";
import httpPouch from "pouchdb-adapter-http";
import mapreduce from "pouchdb-mapreduce";
import replication from "pouchdb-replication";

const sqliteAdapter01 = (sqliteAdapter as any)?.default ?? sqliteAdapter;

PouchDB.plugin(sqliteAdapter01)
  //
  .plugin(httpPouch)
  .plugin(mapreduce)
  .plugin(pouchdbFind)
  .plugin(replication);

export default PouchDB;
