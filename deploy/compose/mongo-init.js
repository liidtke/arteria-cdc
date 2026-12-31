// Initiate the single-node replica set and create the CDC fixture with pre/post images.
try {
  rs.initiate({ _id: 'rs0', members: [{ _id: 0, host: 'mongo:27017' }] });
} catch (e) {
  // Already initiated is fine on repeated starts.
}
for (let i = 0; i < 60; i++) {
  const hello = db.getSiblingDB('admin').runCommand({ hello: 1 });
  if (hello.isWritablePrimary) break;
  sleep(500);
}
const cdc = db.getSiblingDB('cdc_test');
if (!cdc.getCollectionNames().includes('orders')) {
  cdc.createCollection('orders', { changeStreamPreAndPostImages: { enabled: true } });
}
if (cdc.orders.countDocuments() === 0) {
  cdc.orders.insertOne({ _id: 1, status: 'open', amount: NumberDecimal('12.50') });
}
