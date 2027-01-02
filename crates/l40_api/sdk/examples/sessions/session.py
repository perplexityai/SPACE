"""Session logic shared between native CPython and the Python component."""

import json


class Session:
    def __init__(self):
        self.turn = 0
        self.cart = {}
        self.state = ""

    def act(self, request, get):
        tool = request["tool"]
        if tool == "add":
            item, quantity = request["item"], request["quantity"]
            if (
                item not in ("apple", "pear")
                or type(quantity) is not int
                or not 0 < quantity <= 99
            ):
                return "invalid"
            self.cart[item] = self.cart.get(item, 0) + quantity
            return "saved"
        if tool == "quote":
            if not self.cart:
                return "empty"
            prices = get()
            if isinstance(prices, int):
                return "denied:" + str(prices)
            total = sum(prices[item] * quantity for item, quantity in self.cart.items())
            return "cents:" + str(total)
        if tool == "load":
            self.state = request["state"]
            return "loaded"
        if tool == "check":
            return self.state[:4] + ":" + str(len(self.state))
        return "unknown"

    def invoke(self, data, get):
        self.turn += 1
        result = self.act(json.loads(data), get)
        return json.dumps(
            [self.turn, result, self.cart], separators=(",", ":"), sort_keys=True
        ).encode()
