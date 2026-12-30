"""One press of a button such as "Buy tickets", because on most shops it only leads to the cart.

The person gave a yes for it when they asked for the cart. `press_guard.py` still judges every control and says which
held press can lead to a cart. This only decides whether that one press may be made, and what it may send: nothing but
a clear change of a cart, seen in the request itself. When in doubt it stays held, and the person gets the link.
"""
from __future__ import annotations

import asyncio
import re
from urllib.parse import parse_qsl, urlsplit

from nullion.evidence_alignment import same_publisher

from .press_guard import acting_words, pays_here_script, readable_address, spaced_name, starts_purchase

FRAME_SECONDS = 2
# How sites name a cart in an address or an operation. Another name is no clear cart, so its request stays here.
_CART = re.compile(
    r"carts?|baskets?|shoppingbag|warenkorb|einkaufswagen|winkel(?:wagen|mand(?:je)?)|panier|carrito|cesta|carrello|carrinho|koszyk|"
    r"kosik|kosar|varukorg|handlekurv|(?:indkobs)?kurv|ostoskori|sepet|keranjang|(?:ajax)?addto(?:cart|basket|bag)|(?:ajax|mini)cart")
# The only words that may stand beside or after that name. An unknown one could be the order itself.
_HARMLESS = frozenset((
    "add to the my mini ajax api rest wc store shopping bag item items line lines product products variant variants ticket tickets "
    "entry entries update change create set put new remove delete quantity quantities qty count bulk batch multiple section sections "
    "js json php html htm asp aspx jsp do action index v input mutation").split())
_ID = re.compile(r"\d+|v\d+|[0-9a-f]+")
# Words for ordering, paying and confirming, also inside another word, such as "buynow". Too many matches only stop more.
_ORDERS = re.compile(
    r"check-?out|(?<!b)order(?!-?by)|(?<!s)pay(?!-?load)|purchas|buy|(?:one|1)-?click|submit|confirm|complet|finish|finali[sz]|book(?!mark)|"
    r"reserv|subscri|donat|place-?bid|"
    r"zahl|bestell|kasse|kauf|abschlie|bestaetig|bestätig|buchen|buchung|afreken|betaal|betal|kopen|koop|bevestig|boeken|"
    r"commande|paie|achat|achet|caisse|valider|pagar|pago|pagam|compra|pedido|encomend|ordina(?!l|t)|acquist|cassa|conferm|prenot|"
    r"zamow|zamów|zaplac|zapłać|platnosc|płatnoś|objedn|koupit|zaplat|vasarl|vásárl|fizet|rendeles|rendelés|köp|kjop|kjøp|kassa|"
    r"satin-?al|satın-?al|siparis|sipariş|odeme|ödeme|bayar|pesan|oplat|zakaz|kupit|оплат|заказ|куп|оформ|замов|παραγγελ|πληρωμ|αγορ|"
    r"購入|注文|支払|決済|予約|確定|购买|購買|下单|下單|订单|支付|付款|结算|結帳|提交|구매|주문|결제|شراء|اطلب|دفع|הזמנ|תשלום|ऑर्डर|भुगतान|สั่ง|ชำระ")
# A cart that asks who the person is, how they pay or what they agree to is more than a cart.
_PERSONAL = re.compile(
    r"e-?mail|phone|telefo|mobile|(?:first|last|full|given|family|user|card)-?name|vorname|nachname|prenom|prénom|nombre|apellido|cognome|"
    r"address|adress|direcc|indirizzo|endere|street|strasse|straße|post-?code|plz|zip|birth|geburt|passw|(?<![a-z])(?:tel|card|cvv|cvc|iban|agb)"
    r"(?![a-z])|card-?number|terms|consent|agree|accept|akzept|datenschutz|privacy|condi[cz]i?on|conditions|cgv")


def _words(text):
    return re.findall(r"[^\W_]+", spaced_name(text))


def _names_only_a_cart(text):
    """An address path or an operation: from the part with the cart's name on, only harmless words and numbers may follow."""
    parts = [_words(part) for part in text.split("/") if part]
    at = next((at for at, words in enumerate(parts) if any(map(_CART.fullmatch, words)) or _CART.fullmatch("".join(words))), None)
    return at is not None and all(
        word in _HARMLESS or _ID.fullmatch(word) or _CART.fullmatch(word) for words in parts[at:] for word in words)


def _mutation_calls(text):
    """The names that a GraphQL text calls at the top, or None if that is not clear."""
    text = re.sub(r'"""[\s\S]*?"""|"(?:\\.|[^"\\])*"|#[^\n]*', " ", text)
    if re.search(r"\bon\s+\w*mutation", text, re.I):
        return None
    calls, braces, round_ones, counts = [], 0, 0, False
    for found in re.finditer(r"[{}()]|\bfragment\b|\b(?:mutation|query|subscription)\b|\.\.\.|@?\b\w+(?:\s*:)?", text):
        token = found.group()
        if token in "()":
            round_ones += 1 if token == "(" else -1
        elif round_ones:
            continue
        elif token in "{}":
            braces += 1 if token == "{" else -1
        elif not braces:
            counts = token != "fragment" and (counts or token in {"mutation", "query", "subscription"})
        elif braces == 1 and counts:
            if token == "...":
                return None
            if token[0] != "@" and not token.endswith(":"):
                calls.append(token)
    return calls if calls and not braces and not round_ones else None


def _calls(graphql):
    """All names that these texts call, or None if one of them is not clear."""
    calls = [_mutation_calls(text) for text in graphql]
    return None if None in calls else [name for names in calls for name in names]


def names_an_order(url, kind, values, graphql):
    """Whether the address, an operation or a short value of this request says ordering, paying or confirming.

    `kind` is what describe_request() says. `values` are the short values that it sends, `graphql` its GraphQL texts.
    """
    if kind.get("unreadable"):
        return True  # Nobody can say that it names none.
    if kind.get("graphql") == "query":
        return False
    address, calls = urlsplit(readable_address(url)), _calls(graphql)
    # One kind of shop keeps its cart below /checkout. Behind the cart's name, no such word is allowed.
    path = re.sub(r"^/(?:[a-z-]+/)?checkout/(?=cart(?:/|$))", "/", address.path, flags=re.I) if _names_only_a_cart(address.path) else address.path
    return calls is None or any(_ORDERS.search(spaced_name(text)) for text in (
        path, address.query, *kind.get("operations", ()), *calls, *values))


def clearly_a_cart(url, page_url, kind, fields, values, graphql):
    """Whether the request itself changes a cart and nothing beyond it, seen in code alone. `fields` are all names that it sends."""
    if (not same_publisher(url, page_url) or starts_purchase(url)
            or names_an_order(url, kind, values, graphql)):
        return False
    address = urlsplit(readable_address(url))
    operations = [*kind.get("operations", ()), *_calls(graphql)]
    # A name in the query says nothing about another path, which can do anything.
    asks_here = address.path.rstrip("/") in {"", urlsplit(readable_address(page_url)).path.rstrip("/")}
    query = [part for pair in parse_qsl(address.query, keep_blank_values=True) for part in pair] if asks_here else []
    if not all(map(_names_only_a_cart, operations)) or not (
            operations or any(map(_names_only_a_cart, (address.path, *query)))):
        return False
    # Forms also send the name of the button itself, which often is "submit".
    return not any(_ORDERS.search(spaced_name(text)) or _PERSONAL.search(spaced_name(text)) or acting_words(text)
                   for text in (*fields, *kind["address_fields"]) if text.lower() != "submit")


class CartPress:
    """The one press of a visit. `item_url` is the page of the item that the person asked for."""

    def __init__(self, item_url):
        self.item_url = item_url
        self.control, self.used, self.reason = None, False, None
        self._offered, self._sockets = None, []
        self._elsewhere = False  # A new tab or connection after the press. What it sends is not known.

    async def watch(self, context, page):
        """Before the tab opens anything: see its live connections, and keep a site's background worker out of the way."""
        def connected(socket):
            self._sockets.append((page, socket))
            self._elsewhere = self._elsewhere or self.used

        def opened(_tab):
            self._elsewhere = self._elsewhere or self.used

        page.on("websocket", connected)
        page.on("popup", opened)
        session = await context.new_cdp_session(page)  # The setting holds as long as this stays open.
        await session.send("Network.enable")
        await session.send("Network.setBypassServiceWorker", {"bypass": True})

    async def may_press(self, page, held):
        """Whether this held press may be made now. If so, it counts as made, whatever comes of it."""
        if self.used or held.get("why") != "says_so":
            return False
        self.control = held.get("control")
        self.reason = await self._why_not(page, held)
        self.used = self.reason is None
        return self.used

    async def _why_not(self, page, held):
        from playwright.async_api import Error as PlaywrightError

        if not held.get("leads_to_cart"):
            return "unclear_button"
        if not self._on_the_item_page(page.url):
            return "not_the_item_page"
        if any(tab is page and not socket.is_closed() and same_publisher(socket.url.replace("ws", "http", 1), page.url)
               for tab, socket in self._sockets):
            return "live_connection"
        try:
            async with asyncio.timeout(FRAME_SECONDS):
                if await page.evaluate("() => !!navigator.serviceWorker?.controller"):
                    return "background_worker"
                if any(await asyncio.gather(*(frame.evaluate(pays_here_script()) for frame in page.frames))):
                    return "payment_on_page"
        except (PlaywrightError, TimeoutError):
            return "not_checked"
        terms = held.get("control"), tuple(held.get("amounts") or ())
        if self._offered != terms:
            # A button that only fills the cart is better. The model sees the page and chooses once more.
            self._offered = terms
            return "other_button_first"
        return None

    def _on_the_item_page(self, url):
        here, item = urlsplit(url), urlsplit(self.item_url)
        return ((here.scheme, here.netloc, here.path.rstrip("/")) == (item.scheme, item.netloc, item.path.rstrip("/"))
                and set(parse_qsl(item.query)) <= set(parse_qsl(here.query)))

    def result(self, press):
        """What became of it, or None if no such button came up. `press` is what it sent.

        `nothing_sent` means that something was stopped and nothing left that could have changed anything.
        """
        if self.control is None:
            return None
        reason = self.reason
        if self.used:
            reason = "cart_changed" if press and press.filled_cart else "nothing_sent" if press and press.stopped and not self._elsewhere else "pressed"
        return {"control": self.control, "used": self.used, "reason": reason}
