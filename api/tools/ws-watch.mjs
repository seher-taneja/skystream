// Shows what a browser would receive from the live map. Needs Node 22 or newer, no installs.
//   node api/tools/ws-watch.mjs [ws://localhost:8080/ws/live] [minLon,minLat,maxLon,maxLat]
const url = process.argv[2] ?? "ws://localhost:8080/ws/live";
const bbox = (process.argv[3] ?? "-99.5,29.5,-94.5,34.5").split(",").map(Number);

const ws = new WebSocket(url);
const log = (text) => console.log(new Date().toISOString().slice(11, 23), text);

ws.onopen = () => {
  log(`connected, viewport ${bbox}`);
  ws.send(JSON.stringify({ type: "viewport", bbox }));
};
ws.onmessage = ({ data }) => {
  const m = JSON.parse(data);
  switch (m.type) {
    case "snapshot":
      return log(`snapshot  ${m.aircraft.length} aircraft`);
    case "delta":
      return log(`delta     ${m.upserts.length} changed, ${m.removes.length} removed`);
    case "alert":
      return log(`ALERT     ${m.alert.kind} ${m.alert.status} ${m.alert.icao24}: ${m.alert.reason}`);
    case "ping":
      ws.send(JSON.stringify({ type: "pong", server_time: m.server_time }));
      return log("ping      answered");
    default:
      return log(`${m.type}     ${m.message ?? data}`);
  }
};
ws.onerror = () => log("could not connect, or the connection failed");
ws.onclose = ({ code, reason }) => log(`closed    ${code} ${reason}`);
