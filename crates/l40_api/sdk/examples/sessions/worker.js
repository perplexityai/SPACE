// QuickJS exposes the world's freestanding WIT import as globalThis.get.
const cart = {};
let turn = 0;
// Requests, responses, and the loopback catalog are small ASCII JSON fixtures.
const decode = bytes => JSON.parse(String.fromCharCode(...bytes));

function act({ tool, item, quantity }) {
  if (tool === "add") {
    if (!["apple", "pear"].includes(item) || !Number.isInteger(quantity)
        || quantity < 1 || quantity > 99) return "invalid";
    cart[item] = (cart[item] || 0) + quantity;
    return "saved";
  }
  if (tool !== "quote") return "unknown";
  const items = Object.keys(cart);
  if (!items.length) return "empty";
  let prices;
  try {
    prices = decode(get());
  } catch (error) {
    const code = error?.payload ?? error;
    if (typeof code !== "number") throw error;
    return "denied:" + code;
  }
  return "cents:" + items.reduce((sum, key) => sum + cart[key] * prices[key], 0);
}

export function invoke(input) {
  const reply = JSON.stringify([++turn, act(decode(input)), cart]);
  return Uint8Array.from(reply, c => c.charCodeAt(0));
}
