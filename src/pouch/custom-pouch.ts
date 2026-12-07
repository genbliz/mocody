import PouchDB from "pouchdb-core";
import sqliteAdapter from "pouchdb-adapter-node-sqlite";
import pouchdbFind from "pouchdb-find";
import httpPouch from "pouchdb-adapter-http";
import mapreduce from "pouchdb-mapreduce";
import replication from "pouchdb-replication";

const sqliteAdapter01 = (sqliteAdapter as any).default ?? sqliteAdapter;
// const pouchdbFind01 = (pouchdbFind as any).default ?? pouchdbFind;
// const mapreduce01 = (mapreduce as any).default ?? mapreduce;
// const httpPouch01 = (httpPouch as any).default ?? httpPouch;
// const replication01 = (replication as any).default ?? replication;

PouchDB.plugin(sqliteAdapter01)
  //
  .plugin(httpPouch)
  .plugin(pouchdbFind)
  .plugin(mapreduce)
  .plugin(replication);

// console.log("Registered adapters:", Object.keys((PouchDB as any).adapters));

export default PouchDB;
