// The database of the logs (docs/logging.md). Runs once, when the volume is created.
const logs = db.getSiblingDB("logs");

// The user Fluentd writes with. Development credentials
logs.createUser({ user: "logs", pwd: "logs", roles: ["readWrite"] });

logs.logs.createIndexes([{ time: 1 }], { expireAfterSeconds: 7 * 24 * 60 * 60 }); // Kept for 7 days

// Lines of one saga, request or trace, in time order. Not every line has the field, and the ones
// without it stay out of the index
for (const field of ["saga_id", "correlation_id", "trace_id"]) {
  logs.logs.createIndex({ [field]: 1, time: 1 }, { partialFilterExpression: { [field]: { $exists: true } } });
}
