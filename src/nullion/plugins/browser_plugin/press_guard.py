"""Hold back a press that could buy, book, pay, cancel or send before the person confirmed it.

This is a safety check on the page, not a reading of the request. It judges the control that really gets the
event, however it was addressed: by id, selector, name, key or script. The browser tools and the separate
browser worker both use it. When in doubt it holds the press.
"""
from __future__ import annotations

import json
import re
from collections.abc import Mapping
from urllib.parse import unquote, urlsplit

from nullion.plugins.browser_plugin.browser_observation import CHOICE_ROLES, CONTROL_DOM
from nullion.plugins.browser_plugin.crawl4ai_navigation import PRESSABLE_TEXT

# Whole words or stems on a button. A language outside COVERED always counts as doubt.
_SPACED = "|".join((
    # English
    r"buy", r"purchase", r"(?<!(?:sort|sorting|display|ascending|descending) )order(?! by| history| status)", r"(?<!check )pay", r"payment", r"book", r"booking",
    r"reserve", r"reservation", r"confirm", r"cancel", r"subscribe", r"unsubscribe", r"send", r"submit",
    r"donate", r"bid", r"rent now", r"complete", r"finish", r"delete", r"enrol+", r"1-click", r"one-click", r"get tickets?",
    r"paypal", r"venmo", r"klarna", r"pre-?order", r"re-?order", r"rebook", r"reschedule",
    # "Check schedule" only looks up a timetable, if the text starts that way. "Eye check Schedule" makes an appointment.
    r"(?<!(?:view|see|show|full|my|the|^(?:check|find)) )schedule",
    r"(?<!(?:view|see|show|my|the) )request", r"renew", r"upgrade", r"start (?:\w+ ){0,2}trial", r"sign ?up", r"register", r"join", r"rsvp",
    r"transfer", r"withdraw", r"publish", r"(?<!(?:view|see|show|read|full|the|this) )post", r"(?<!(?:view|see|show|read) )reply",
    # The same in the most common other languages
    r"registrieren", r"veröffentlichen", r"verlängern", r"überweisen", r"antworten", r"s.inscrire", r"publier", r"renouveler",
    r"répondre", r"transférer", r"registrarse", r"inscribirse", r"publicar", r"renovar", r"responder", r"transferir",
    r"solicitar", r"cadastr\w*", r"inscrever", r"registrati", r"iscriviti", r"pubblica", r"rinnova", r"rispondi",
    r"richiedi", r"zarejestruj", r"opublikuj", r"зарегистрир\w*", r"опублик\w*", r"продлить", r"ответить",
    # German, Dutch
    r"kaufen", r"bestell\w*", r"kostenpflichtig\w*", r"zahl\w*", r"bezahl\w*", r"buch(?:en|ung)\w*", r"reservier\w*",
    r"bestätig\w*", r"stornier\w*", r"abschicken", r"absenden", r"senden", r"kündigen", r"abonnieren", r"spenden",
    r"abschließen", r"kopen", r"koop", r"betal\w*", r"boek\w*", r"reserveer\w*", r"bevestig\w*", r"annuleer\w*", r"annuleren",
    r"verstuur\w*", r"verzend\w*", r"afronden",
    # French, Spanish, Portuguese, Italian, Catalan, Romanian
    r"achet\w*", r"command(?:er|ez)", r"pay(?:er|ez)", r"réserv\w*", r"confirm\w*", r"annul\w*", r"envoyer", r"valider", r"abonner",
    r"s.abonner", r"finaliser", r"compr(?:ar|a|e|o|ue|ez)", r"ped(?:ir|ido)", r"pag(?:ar|a|o|ue|amento|amiento|ament)", r"reserv\w*", r"cancel(?:ar|a|e|lar)",
    r"anul\w*", r"enviar?", r"finalizar", r"suscrib\w*", r"assinar", r"encomendar", r"acquist\w*", r"ordina", r"paga(?:re)?", r"prenot\w*",
    r"conferm\w*", r"invia(?:re)?", r"disdi\w*", r"abbonati", r"cumpăr\w*", r"comand\w*", r"plăt\w*", r"rezerv\w*", r"trimite\w*",
    # Polish, Czech, Slovak, Croatian, Slovene, Hungarian
    r"kup\w*", r"zam[óo]w\w*", r"zapłać", r"płac\w*", r"zarezerw\w*", r"potwierd\w*", r"anuluj", r"wyślij", r"koup\w*", r"kúp\w*", r"objedn\w*",
    r"zaplat\w*", r"platit", r"potvrd\w*", r"zruš\w*", r"odeslat", r"odosla\w*", r"plati", r"naruč\w*", r"otkaži", r"pošalji", r"pošlji", r"prekliči",
    r"vásárl\w*", r"megrendel\w*", r"rendel\w*", r"fizet\w*", r"foglal\w*", r"megerősít\w*", r"lemond\w*", r"küldés", r"törlés",
    # Swedish, Norwegian, Danish, Finnish
    r"köp\w*", r"kjøp\w*", r"køb\w*", r"beställ\w*", r"bestill\w*", r"bestil\w*", r"betala\w*", r"bok(?:a|ning)", r"booke",
    r"bekräft\w*", r"bekreft\w*", r"bekræft\w*", r"avbok\w*", r"avbest\w*", r"afbest\w*", r"skicka", r"osta", r"tilaa\w*", r"maksa\w*", r"varaa\w*", r"vahvista\w*", r"peru\w*", r"lähetä",
    # Turkish, Indonesian, Malay, Vietnamese
    r"satın al\w*", r"sipariş\w*", r"öde\w*", r"rezervasyon\w*", r"onayla\w*", r"iptal\w*", r"gönder\w*", r"beli", r"bayar", r"pesan", r"konfirmasi", r"batalkan", r"kirim",
    r"tempah", r"sahkan", r"batal", r"hantar", r"mua", r"đặt\w*", r"thanh toán", r"xác nhận", r"hủy", r"huỷ", r"gửi",
    # Greek, Russian, Ukrainian, Bulgarian
    r"αγορ\w*", r"παραγγελ\w*", r"πληρωμ\w*", r"πληρώ\w*", r"κράτηση", r"κρατήσ\w*", r"επιβεβαίωσ\w*", r"ακύρωσ\w*", r"αποστολή",
    r"куп\w*", r"заказ\w*", r"оформ\w*", r"оплат\w*", r"заброн\w*", r"брон\w*", r"подтверд\w*", r"отмен\w*", r"отправ\w*", r"записаться",
    r"замов\w*", r"сплат\w*", r"підтверд\w*", r"скасу\w*", r"надісла\w*", r"поръч\w*", r"плат\w*", r"резерв\w*", r"потвърд\w*", r"отказ\w*", r"изпрат\w*",
))
# Of the words above, those that only send a form. See sendsOneSearch.
_SEND = "|".join((
    r"submit", r"send", r"abschicken", r"absenden", r"senden", r"envoyer", r"valider", r"enviar?", r"invia(?:re)?", r"verstuur\w*",
    r"verzend\w*", r"wyślij", r"odeslat", r"odosla\w*", r"skicka", r"lähetä", r"gönder\w*", r"kirim", r"hantar", r"gửi", r"отправ\w*",
    r"надісла\w*", r"изпрат\w*",
))
_SEND_ATTACHED = "送信|提交|发送|送出|보내기|إرسال|שלח|भेजें|ส่ง"
# Of the words above, those that only make an account. See closesSignIn.
_SIGN_UP = "|".join((
    r"sign ?up", r"register", r"join", r"enrol+", r"registrieren", r"s.inscrire", r"registrarse", r"inscribirse", r"cadastr\w*",
    r"inscrever", r"registrati", r"iscriviti", r"zarejestruj", r"зарегистрир\w*",
))
_SIGN_UP_ATTACHED = "会員登録|注册|註冊|가입"
# Of the words above, those that on most shops only lead to the cart. See leadsToCart. Ordering and booking stay out.
_TO_BUY = "|".join((
    r"buy", r"purchase", r"get tickets?", r"kaufen", r"kopen", r"koop", r"achet\w*", r"compr(?:ar|a|e|o|ue|ez)", r"acquist\w*", r"cumpăr\w*",
    r"kup\w*", r"koup\w*", r"kúp\w*", r"vásárl\w*", r"köp\w*", r"kjøp\w*", r"køb\w*", r"osta", r"satın al\w*", r"beli", r"mua",
    r"αγορ\w*", r"куп\w*",
))
_TO_BUY_ATTACHED = "購入|買う|购买|購買|구매|شراء|اشتر|קנ|רכוש|खरीद|ซื้อ"
_AT_ONCE = r"(?:^|[^a-z])(?:pay|payment|(?:apple|google|shop|amazon)-?pay|paypal|one-?click|1-?click|place-?order|buy-?(?:it-?)?now|express|instant)(?:[^a-z]|$)"
# On a cookie notice these words buy nothing. See cookieNotice.
_ACCEPT = r"accept|annehmen|accepter|aceptar|aceitar|accetta|принять"
# Scripts without spaces, and those that attach words to each other. 確認 confirms in Chinese. After を it is Japanese
# and only checks something, such as free times. What it checks still counts by its own words.
_ATTACHED = "|".join((
    "会員登録", "投稿", "返信", "振込", "注册", "註冊", "发布", "發布", "回复", "回覆", "续费", "转账", "가입", "게시", "답글", "송금",
    "購入", "買う", "注文", "支払", "決済", "予約(?!状況|照会|一覧)", "確定", "解約", "退会", "(?:受け?取り?|出席|参加|欠席)を確認", "取消", "取り消", "キャンセル", "送信", "申し込", "申込",
    "购买", "購買", "下单", "下單", "订单", "支付", "付款", "结算", "結帳", "预订", "预约", "預訂", "預約", "确认", "(?<!を)確認", "取消", "提交", "发送", "送出", "立即购",
    "구매", "주문", "결제", "예약", "확인", "취소", "보내기", "신청",
    "شراء", "اشتر", "اطلب", "دفع", "ادفع", "احجز", "حجز", "تأكيد", "إلغاء", "إرسال",
    "קנ", "רכוש", "הזמ", "תשלום", "שלם", "אישור", "אשר", "ביטול", "בטל", "שלח",
    "खरीद", "ऑर्डर", "भुगतान", "बुक", "पुष्टि", "रद्द", "भेजें", "ซื้อ", "สั่ง", "ชำระ", "จอง", "ยืนยัน", "ยกเลิก", "ส่ง",
))
# Opening the address of such a link can already do it. "Book" or "Buy" on a link usually only starts something.
_LAST_WORDS = "|".join((
    r"confirm\w*", r"cancel(?:ar|a|e|lar)?", r"pay", r"delete", r"submit", r"send", r"unsubscribe", r"place (?:your |my |the )?order", r"complete",
    r"bestätig\w*", r"stornier\w*", r"bezahl\w*", r"abbestellen", r"löschen", r"absenden", r"kündigen", r"bevestig\w*", r"annuleer\w*",
    r"betal\w*", r"annul\w*", r"payer", r"envoyer", r"supprimer", r"valider", r"désabonner", r"pagar", r"enviar?", r"anul\w*", r"eliminar",
    r"conferm\w*", r"paga(?:re)?", r"invia(?:re)?", r"elimina", r"disdi\w*", r"potwierd\w*", r"anuluj", r"zapłać", r"wyślij", r"usuń",
    r"potvrd\w*", r"zruš\w*", r"zaplat\w*", r"bekräft\w*", r"bekreft\w*", r"bekræft\w*", r"avbok\w*", r"onayla\w*", r"iptal\w*",
    r"подтверд\w*", r"отмен\w*", r"оплат\w*", r"отправ\w*", r"удалить", r"підтверд\w*", r"скасу\w*", r"επιβεβαίωσ\w*", r"ακύρωσ\w*",
))
_LAST_ATTACHED = "確定|解約|退会|取消|取り消|キャンセル|支払|送信|解除|支付|付款|确认|(?<!を)確認|提交|删除|刪除|결제|확인|취소|삭제|تأكيد|إلغاء|ادفع|אישור|ביטול|שלם|पुष्टि|रद्द|ยืนยัน|ยกเลิก|ชำระ"
_MESSAGE_FIELD = (r"message|comment|reply|respond|nachricht|kommentar|antwort|bericht|réponse|répondre|mensaje|comentario|respuesta|"
                  r"mensagem|comentário|resposta|messaggio|commento|risposta|wiadomość|komentarz|сообщени|комментар|ответ|повідомлен|"
                  r"meddelande|mesaj|yorum|メッセージ|コメント|返信|消息|留言|评论|評論|回复|메시지|댓글|답글|رسالة|تعليق|הודעה|תגובה")
_MONEY = (r"(?:\p{Sc}|(?<!\p{L})(?:USD|EUR|GBP|CHF|CAD|AUD|JPY|INR|CNY|SEK|NOK|DKK|PLN|CZK|HUF|BRL|MXN|TRY|Rs|kr|zł|Kč|Ft|lei)(?!\p{L})\.?)"
          r"\s*\d[\d.,'’]*|\d[\d.,'’]*\s*(?:\p{Sc}|(?:USD|EUR|GBP|CHF|CAD|AUD|JPY|INR|CNY|SEK|NOK|DKK|PLN|CZK|HUF|BRL|MXN|TRY|kr|zł|Kč|Ft|lei)(?!\p{L}))")
COVERED = ("en", "de", "nl", "fr", "es", "pt", "it", "ca", "ro", "pl", "cs", "sk", "hr", "sl", "hu", "sv", "no", "nb", "nn", "da", "fi",
           "tr", "id", "ms", "vi", "el", "ru", "uk", "bg", "ja", "zh", "ko", "ar", "he", "iw", "hi", "th")
# What a person tells about themselves or to others. See repeats.
_ABOUT_PEOPLE = (r"(?:^|[^\p{L}])(?:(?:first|last|full|user|your|sur)?-?\s*name|phone|mobile|e-?mail|address|contact|birth(?:-?\s*(?:day|date))?|city|street|zip|postal|company|passport|ssn|review|feedback|post|vor-?name|nachname|telefon|"
                 r"adresse|kontakt|bewert\p{L}*|nom|prénom|téléphone|courriel|avis|nombre|apellidos?|teléfono|correo|dirección|reseña|cognome|telefono|"
                 r"indirizzo|recension\p{L}*|naam|telefoon|adres)(?![\p{L}])|имя|телефон|адрес|отзыв|名前|氏名|電話|住所|姓名|电话|電話|地址|이름|전화|주소")
# Names of what a person orders, books or ends, as starts of words. See onlySends.
_ABOUT = (r"appointment|account|subscri|cancell|charge|fees?(?!\p{L})|price|invoice|rechnung|termin|konto|künd|storn|abonn|rendez-vous|compte|"
          r"résili|cita(?!\p{L})|cuenta|suscri|conta(?!\p{L})|assinatura|appuntament|abbonament|afspra|opzeg|wizyt|rezerw|запис|счет|счёт|аккаунт|подписк|"
          r"アカウント|料金|退会|账户|帳戶|费用|계정|요금|حساب|موعد|חשבון|תור|खाता|บัญชี")
# Words that agree to something. Such a button is never just a step on the way to the last one.
_AGREE = (r"agree|consent|zustimm|stimme .*zu|einverstanden|akkoord|d.accord|consen[st]|de acuerdo|acepto|concord|acconsent|zgadzam|souhlas|"
          r"godkänn|godkjenn|godkend|hyväksy|согласен|согласна|同意|承諾|동의|أوافق|מסכימ|सहमत|ยอมรับ|ยินยอม")
# Names that developers give to such controls, in any language of the page.
_NAMED = (r"(?:^|[^a-z])(?:buy|purchase|pay|payment|place-?order|(?:submit|complete|confirm|cancel|send|finish)-?(?:the-?)?"
          r"(?:order|booking|reservation|purchase|payment|appointment)|order-?(?:submit|now|confirm)|book-?(?:now|it|submit)|"
          r"(?:booking|reservation|payment)-?(?:submit|confirm|complete)|one-?click|1-?click|reserve)(?:[^a-z]|$)")
# A whole part of the path, or a parameter. "/blog/how-to-pay-rent" is only a title.
_ACTING = (r"(?:buy|buy-?now|purchase|pay|cancel|confirm|unsubscribe|opt-?out|one-?click|1-?click|delete|submit|order-?(?:now|confirm)|"
           r"(?:place|cancel|confirm|submit|pay|complete|delete)-?(?:order|booking|reservation|appointment|payment|purchase|subscription|account))")
_ACTING_ADDRESS = r"/" + _ACTING + r"(?:\.[a-z]+)?(?=$|[/?])|[?&=]" + _ACTING + r"(?=$|[&=])"
# Whole parts of the path here too, so an article about paying is no checkout.
_CHECKOUT_PATH = (r"/(?:(?:[a-z0-9]+-)?(?:checkouts?|basket|billing|place-?order|review-?order)(?:-[a-z0-9]+){0,2}|"
                  r"(?:secure-)?payments?(?:-(?:details|methods?|info|information|options?|step))?|pay|"
                  r"(?:shopping-|view-)?cart|purchase|confirm(?:ation)?|(?:order|booking|payment)-confirmation)(?:\.[a-z]+)?(?=$|/)")
_MASKED_CARD = r"[•*∙·●]{2,}[\s-]*\d{2,4}(?!\d)|(?:ending in|endet auf|terminant par|que termina en|terminada em|che termina con)\s*\d{2,4}"

_JUDGE = CONTROL_DOM + PRESSABLE_TEXT + """
  const buttonParts = 'button,[role="button"],input[type="submit" i],input[type="button" i],input[type="image" i]';
  const words = new RegExp(""" + json.dumps(r"(?<![\p{L}\p{N}])(?:" + _SPACED.replace(r"\w", r"[\p{L}\p{N}]") + "|" + _ACCEPT + r")(?![\p{L}\p{N}])|" + _ATTACHED) + """, 'iu');
  const withoutAccept = new RegExp(""" + json.dumps(r"(?<![\p{L}\p{N}])(?:" + _SPACED.replace(r"\w", r"[\p{L}\p{N}]") + r")(?![\p{L}\p{N}])|" + _ATTACHED) + """, 'iu');
  const named = new RegExp(""" + json.dumps(_NAMED) + """);
  const acts = new RegExp(""" + json.dumps(_ACTING_ADDRESS) + """, 'i');
  const lastWords = new RegExp(""" + json.dumps(r"(?<![\p{L}\p{N}])(?:" + _LAST_WORDS.replace(r"\w", r"[\p{L}\p{N}]") + r")(?![\p{L}\p{N}])|" + _LAST_ATTACHED) + """, 'iu');
  const money = new RegExp(""" + json.dumps(_MONEY) + """, 'giu');
  const spaced = text => text.replace(/([a-z0-9])([A-Z])/g, '$1-$2').toLowerCase().replace(/[_+]/g, '-');
  const detailTokens = /^(?:cc-|name$|given-name|family-name|email|tel|street-address|address-line)/;
  // A component often shows words that stand outside its button.
  const slotted = el => controlNodes(el, 'slot').flatMap(slot => slot.assignedNodes({flatten: true})).map(node => node.textContent).join(' ');
  const label = el => (el.getAttribute('aria-label') || el.innerText || el.textContent || slotted(el) || el.value || el.getAttribute('title')
      || el.getAttribute('alt') || '').normalize('NFKC').replace(/\\s+/g, ' ').trim();
  // Words in parts of their own can stand apart only by their style. Their text then runs together, like "Placeyourorder".
  const parted = el => {
    const parts = document.createTreeWalker(el, NodeFilter.SHOW_TEXT), found = [];
    while (parts.nextNode()) if (parts.currentNode.data.trim() && parts.currentNode.parentElement?.getClientRects().length) found.push(parts.currentNode.data);
    return found.length > 1 ? found.join(' ') : '';
  };
  // A picture can carry the words, and an accessible name can differ from what is shown.
  const wordsOn = el => [el.getAttribute('aria-label'), el.innerText || el.textContent, parted(el), slotted(el), el.matches('input') ? el.value : '',
      el.getAttribute('title'), el.getAttribute('alt'), ...controlNodes(el, '[aria-label],[alt],[title],title').slice(0, 12)
        .map(part => part.getAttribute('aria-label') || part.getAttribute('alt') || part.getAttribute('title') || part.textContent)]
    .map(text => (text || '').normalize('NFKC').replace(/\\s+/g, ' ').trim()).filter(Boolean);
  const namesOf = el => ['id', 'name', 'value', 'formaction', 'data-testid', 'data-test', 'data-action', 'data-qa', 'jsname', 'class']
      .map(name => el.getAttribute(name) || '').join(' ').replace(/([a-z0-9])([A-Z])/g, '$1-$2').toLowerCase().replace(/_/g, '-');
  const says = (el, list=words) => {
    // A whole result card can be one button. The middle of its long text describes the offer, not the press.
    const shown = wordsOn(el).flatMap(text => text.length <= 80 ? [text] : [text.slice(0, 40), text.slice(-40)]);
    return shown.some(text => list.test(text)) || named.test(namesOf(el));
  };
  // The words of a link that finishes something are short. A longer text is the title of a page.
  const finishes = el => wordsOn(el).some(text => {
    const found = lastWords.exec(text), count = text.split(' ').length;
    return !!found && text.length <= 40 && (count <= 3 || count <= 6 && found.index === 0);
  });
  const ownParts = 'form,dialog,[role="dialog"],[role="alertdialog"]';
  const pricesIn = box => (box.innerText || box.textContent || '').normalize('NFKC').match(money);
  // The part of the page that a person sees with this control: its form or dialog, or else the closest part with a price.
  const partAround = el => {
    const own = composedClosest(el, ownParts);
    for (let box = own || el; box; box = box.parentElement || box.getRootNode()?.host) if (pricesIn(box)) return box;
    return own || document.body;
  };
  const amountsBy = el => [...new Set((pricesIn(partAround(el)) || []).map(text => text.replace(/\\s/g, '').replace(/[.,'’]+$/, '')))].slice(0, 60);
  // "Accept" on a cookie notice buys nothing. Only a small box over the page counts, without prices or fields to fill in.
  // Any other word that can commit, such as "Confirm" or "Cancel", counts there as anywhere.
  const cookieNotice = el => {
    if (says(el, withoutAccept) || wordsOn(el).some(text => lastWords.test(text))) return false;
    for (let box = el, step = 0; box && box !== document.body && step < 10; step++, box = box.parentElement || box.getRootNode()?.host) {
      if (!box.matches('dialog,[role="dialog"],[role="alertdialog"],[role="region"],[id*="cookie" i],[class*="cookie" i],[id*="consent" i],[class*="consent" i]')
          && !['fixed', 'sticky'].includes(getComputedStyle(box).position)) continue;
      const text = box.innerText || '', size = box.getBoundingClientRect();
      if (size.width * size.height > innerWidth * innerHeight * 0.8) continue;
      if (/cookie|クッキー|쿠키|קוקי|файлы? куки|ملفات تعريف الارتباط/i.test(text) && text.length < 1500) return !text.match(money)
          && !controlNodes(box, 'input,select,textarea').some(field => !['checkbox', 'radio', 'hidden', 'button', 'submit'].includes(field.type));
    }
    return false;
  };
  // The button of an open sign-in panel only closes that panel again. A site can open it by itself, and then it covers the
  // page. The panel has to hold an empty sign-in field, and the button may say nothing else that can commit.
  const signUp = new RegExp(""" + json.dumps(r"(?<![\p{L}\p{N}])(?:" + _SIGN_UP.replace(r"\w", r"[\p{L}\p{N}]") + r")(?![\p{L}\p{N}])|" + _SIGN_UP_ATTACHED) + """, 'giu');
  const closesSignIn = el => {
    if (el.getAttribute('aria-expanded') !== 'true' || composedClosest(el, 'a[href]')) return false;
    if (says(el, {test: text => words.test(text.replace(signUp, ' '))}) || wordsOn(el).some(text => text.match(money))) return false;
    const panel = el.getRootNode().getElementById?.(el.getAttribute('aria-controls') || '');
    if (!panel || panel.contains(el) || el.contains(panel)) return false;
    const shown = part => part.getClientRects().length > 0 && getComputedStyle(part).visibility === 'visible';
    const fields = [...panel.querySelectorAll('input,select,textarea')].filter(shown);
    return shown(panel) && !(panel.innerText || '').normalize('NFKC').match(money)
      && fields.some(field => field.type === 'password' && !(field.getAttribute('autocomplete') || '').toLowerCase().includes('new-password'))
      && fields.every(field => ['checkbox', 'radio', 'button', 'submit', 'image', 'reset'].includes(field.type) || !field.value);
  };
  // Payment fields, filled personal details or a stored card.
  const paysHere = () => {
    if (controlNodes(document, 'input,select,textarea').some(el => el.getClientRects().length
        && ((el.getAttribute('autocomplete') || '').toLowerCase().split(/\\s+/).some(token => token.startsWith('cc-')
              || el.value && detailTokens.test(token))
            || el.value && ['email', 'tel', 'password'].includes((el.type || '').toLowerCase())))) return true;
    const texts = [document.body, ...controlNodes(document, '*').filter(el => el.shadowRoot).flatMap(el => [...el.shadowRoot.children])];
    return texts.some(part => new RegExp(""" + json.dumps(_MASKED_CARD) + """, 'i').test(part?.innerText || ''));
  };
  let checkoutPage;
  const checkout = () => checkoutPage ??= new RegExp(""" + json.dumps(_CHECKOUT_PATH) + """).test(
      spaced(location.pathname + (location.hash.startsWith('#/') ? location.hash.slice(1).split('?')[0] : ''))) || paysHere();
  const unknownLanguage = el => {
    if (/[^\\p{sc=Latin}\\p{sc=Greek}\\p{sc=Cyrillic}\\p{sc=Han}\\p{sc=Hiragana}\\p{sc=Katakana}\\p{sc=Hangul}\\p{sc=Arabic}\\p{sc=Hebrew}\\p{sc=Devanagari}\\p{sc=Thai}\\p{sc=Common}\\p{sc=Inherited}\\P{L}]/u
        .test(wordsOn(el).join(' '))) return true;
    const language = (composedClosest(el, '[lang]')?.getAttribute('lang') || '').toLowerCase().split(/[-_]/)[0];
    return !!language && !""" + json.dumps(COVERED) + """.includes(language);
  };
  const searches = el => {
    const form = el.form || composedClosest(el, 'form');
    // Some sites put the whole page into one form, with a search field at the top.
    return !!composedClosest(el, '[role="search"]') || !!form?.querySelector?.('input[type="search" i],[role="searchbox"]')
        && form.querySelectorAll('button,input[type="submit" i],input[type="button" i],input[type="image" i]').length <= 3;
  };
  // Many sites call the button of their search "Submit". The form has to ask for a page with one field only, and that field
  // has to be marked as a search in the page's code. If only its name says so, "Send" can still send a question to someone.
  const sendOnly = new RegExp(""" + json.dumps(r"(?<![\p{L}\p{N}])(?:" + _SEND.replace(r"\w", r"[\p{L}\p{N}]") + r")(?![\p{L}\p{N}])|" + _SEND_ATTACHED) + """, 'giu');
  const sendsOneSearch = button => {
    const form = button.form;
    if (!form || posts(button) || unknownLanguage(button) || (form.innerText || '').normalize('NFKC').match(money)) return false;
    // Some sites put the whole page into one form. There, a button can be about anything.
    if (partsOf(form).filter(el => ['submit', 'button', 'image'].includes(el.type)).length > 3) return false;
    const fields = partsOf(form).filter(el => !['submit', 'button', 'image', 'reset', 'fieldset', 'output'].includes(el.type));
    const field = fields.find(el => el.type !== 'hidden');
    if (fields.length !== 1 || !['text', 'search'].includes(field?.type)) return false;
    const action = new URL(button.getAttribute('formaction') || form.getAttribute('action') || '', location.href);
    if (!['http:', 'https:'].includes(action.protocol) || named.test(spaced(action.pathname)) || acts.test(spaced(action.pathname + action.search))) return false;
    const marked = field.type === 'search' || field.matches('[role="searchbox"],[enterkeyhint="search" i]');
    const asks = [field.getAttribute('aria-label'), field.placeholder, ...[...field.labels || []].map(part => part.innerText)].join(' ');
    if (!marked && (!/^(?:q|search|keywords?)$/i.test(field.name) || messageField.test(asks))) return false;
    return !says(button, {test: text => words.test(text.replace(marked ? sendOnly : /(?<![\\p{L}\\p{N}])submit(?![\\p{L}\\p{N}])/giu, ' '))});
  };
  const messageField = new RegExp(""" + json.dumps(_MESSAGE_FIELD) + """, 'i');
  // The question of a dialog counts for all its buttons. A long panel can also have a section with such a name, like the
  // booking options among the filters of a search. That name counts only for the buttons of its own section, and only
  // if the panel's title is harmless, that section has switches of its own and other sections with harmless names stand beside it.
  // A name for a last step, such as "Cancel booking", still counts for the whole dialog, and so does a button that sends a form.
  const within = (outer, node) => {
    while (node && node !== outer) node = node.parentElement || node.getRootNode()?.host;
    return !!node;
  };
  // A field called "elements" or "method" hides that part of its form, so the form's own parts are read past it.
  const partsOf = form => [...Reflect.get(HTMLFormElement.prototype, 'elements', form)];
  const methodOf = form => (form.getAttribute('method') || 'get').toLowerCase();
  const posts = button => !!button?.form && ['submit', 'image'].includes((button.type || '').toLowerCase())
      && (button.getAttribute('formmethod') || methodOf(button.form)).toLowerCase() === 'post';
  const asksToCommit = el => {
    const box = composedClosest(el, 'dialog,[role="dialog"],[role="alertdialog"]');
    if (!box) return false;
    const commits = text => words.test((text || '').normalize('NFKC').slice(0, 120));
    const titles = [box.getAttribute('aria-label'), ...(box.getAttribute('aria-labelledby') || '').split(/\\s+/).filter(Boolean)
        .map(id => box.getRootNode().getElementById?.(id)?.innerText)];
    const headings = controlNodes(box, 'h1,h2,h3,[role="heading"]').filter(part => part.innerText?.trim());
    const asking = headings.filter(part => commits(part.innerText));
    if (titles.some(commits)) return true;
    if (!asking.length) return false;
    if (box.matches('[role="alertdialog"]') || asking.includes(headings[0]) || posts(composedClosest(el, buttonParts))
        || headings.some(part => lastWords.test(part.innerText.normalize('NFKC').slice(0, 120)))) return true;
    // The widest section around this heading that has no other heading.
    const sectionOf = part => {
      let widest = null;
      for (let node = part; node && node !== box; node = node.parentElement || node.getRootNode()?.host) {
        if (!node.matches('section,fieldset,[role="group"],[role="region"]')) continue;
        if (headings.some(other => other !== part && within(node, other))) break;
        widest = node;
      }
      return widest;
    };
    const own = section => section && !within(section, el)
        && !!section.querySelector('[aria-pressed],[role="switch"],[role="checkbox"],input[type="checkbox" i]');
    const others = new Set(headings.filter(part => !commits(part.innerText)).map(sectionOf)
        .filter(section => section && !asking.some(part => within(section, part))));
    return others.size < 2 || !asking.every(part => own(sectionOf(part)));
  };
  // Whether a held button says only that something can be bought, like "Buy tickets". Any other word that can commit, such
  // as "Pay" or "Place order", a form that names buying, a dialog and a checkout page speak against it.
  const toBuy = new RegExp(""" + json.dumps(r"(?<![\p{L}\p{N}])(?:" + _TO_BUY.replace(r"\w", r"[\p{L}\p{N}]") + r")(?![\p{L}\p{N}])|" + _TO_BUY_ATTACHED) + """, 'giu');
  const atOnce = new RegExp(""" + json.dumps(_AT_ONCE) + """);
  const leadsToCart = control => {
    const texts = wordsOn(control), without = text => text.replace(toBuy, ' ');
    const action = control.form && ['submit', 'image'].includes(control.type) ? control.form.getAttribute('action') || '' : '';
    // A form that opens another tab sends before that tab has any rules.
    const opens = control.form && (control.getAttribute('formtarget') || control.form.getAttribute('target') || '_self');
    return !(opens && opens !== '_self') && (control.matches(buttonParts) || control.getAttribute('href')?.trim() === '#')
        && texts.some(text => without(text) !== text)
        && texts.every(text => text.length <= 40 && !lastWords.test(text) && !words.test(without(text)))
        && !atOnce.test(namesOf(control)) && !named.test(spaced(action)) && !acts.test(spaced(action))
        && !asksToCommit(control) && !checkout() && !unknownLanguage(control);
  };
  // Whether a held button says only that something is sent, like "Submit", on a page that says nothing about an order, a
  // booking, an account or money. The press still needs a yes. Only its card is shorter.
  const starts = new RegExp(""" + json.dumps(r"(?<![\p{L}\p{N}])(?:" + "|".join((_SPACED, _LAST_WORDS)).replace(r"\w", r"[\p{L}\p{N}]") + "|" + _ABOUT + ")|" + _ATTACHED + "|" + _LAST_ATTACHED) + """, 'iu');
  const onlySends = control => {
    const without = text => text.normalize('NFKC').replace(sendOnly, ' ');
    // Here a word counts with any ending, such as "reservations".
    const commits = text => starts.test(without(text)) || /\\p{Sc}/u.test(text) || money.test(text.normalize('NFKC'));
    if (!control.matches(buttonParts) || !wordsOn(control).some(text => without(text) !== text) || named.test(namesOf(control))
        || asksToCommit(control) || checkout() || unknownLanguage(control)) return false;
    const fields = controlNodes(document, 'input,select,textarea');
    if (fields.some(el => ['date', 'time', 'datetime-local', 'month', 'week'].includes((el.getAttribute('type') || '').toLowerCase()))) return false;
    // What the page is about often stands far from the button, so all of it counts.
    const roots = [document, ...controlNodes(document, '*').map(el => el.shadowRoot).filter(Boolean)];
    const texts = [document.title, ...roots.flatMap(root => root === document ? [document.body] : [...root.children]).map(part => part?.innerText),
        ...fields.map(el => el.value), ...controlNodes(document, '[aria-label],[placeholder],[title],[alt]')
          .flatMap(el => ['aria-label', 'placeholder', 'title', 'alt'].map(name => el.getAttribute(name)))];
    const addresses = [location.pathname + location.search + location.hash, control.getAttribute('formaction'), ...[...document.forms].map(form => form.getAttribute('action'))]
        .map(text => spaced(text || ''));
    return ![...texts, ...addresses.map(text => text.replace(/[^\\p{L}\\p{N}]+/gu, ' '))].some(text => { money.lastIndex = 0; return text && commits(text); })
        && !addresses.some(text => acts.test(text.replace(/submit/g, '')) || named.test(text));
  };
  // Whether such a button may be pressed again and again under one yes, like the answers of a quiz. Not if it says "send", and not
  // on a page with a field for a message, a review or contact details.
  const aboutPeople = new RegExp(""" + json.dumps(_ABOUT_PEOPLE) + """, 'iu');
  const repeats = control => {
    const submits = text => text.normalize('NFKC').replace(/(?<![\\p{L}\\p{N}])(?:submit|valider)(?![\\p{L}\\p{N}])|提交/giu, ' ');
    if (says(control, {test: text => words.test(submits(text))})) return false;
    if (controlNodes(document, 'textarea,[contenteditable]:not([contenteditable="false" i]),[role="textbox"]').length) return false;
    return !controlNodes(document, 'input').some(field => field.type !== 'hidden' && (['email', 'tel', 'password', 'url', 'file'].includes(field.type)
        || (field.getAttribute('autocomplete') || '').toLowerCase().split(/\\s+/).some(token => detailTokens.test(token) || token === 'username')
        || [field.getAttribute('aria-label'), field.placeholder, spaced(field.name || ''), spaced(field.id || ''), nameOfField(field)].some(text => text && (messageField.test(text) || aboutPeople.test(text)))));
  };
  const nameOfField = field => [...[...field.labels || []].map(part => part.innerText), ...(field.getAttribute('aria-labelledby') || '').split(/\\s+/).filter(Boolean)
      .map(id => field.getRootNode().getElementById?.(id)?.innerText || '')].join(' ');
  // Text that the page makes pressable without calling it a button. The press can hit any part of it, such as its price.
  const textAround = el => { while (el && !(el.nodeType === 1 && pressableText(el))) el = composedParent(el); return el || null; };
  // Why this press needs a yes, or null. A page that cannot be judged counts as doubt.
  const mayCommit = target => {
    try { return judge(target); } catch { return {why: 'not_judged', control: ''}; }
  };
  const judge = target => {
    if (!target?.matches) return null;
    const button = composedClosest(target, buttonParts);
    // A link can run a script instead of opening an address, also one that is marked as a button or holds one.
    // What its scripts are called counts like a name for developers.
    const runs = composedClosest(target, 'a[href]');
    if (runs?.protocol === 'javascript:') {
      const scripts = [runs.getAttribute('href'), ...[runs, button, target].map(el => el?.getAttribute('onclick'))];
      if (scripts.some(text => named.test(spaced(text || '').replace(/%[0-9a-f]{2}/g, ' '))))
        return {why: 'says_so', control: label(button || runs).slice(0, 80), amounts: amountsBy(button || runs)};
    }
    const sends = !!button?.form && ['submit', 'image'].includes((button.type || '').toLowerCase());
    if (!button && composedClosest(target, 'input,select,textarea,option,label')) return null;
    const choices = """ + json.dumps(",".join(f'[role="{role}"]' for role in CHOICE_ROLES)) + """;
    const choice = !sends && composedClosest(target, choices), inner = choice && (button || composedClosest(target, 'a[href]'));
    // A choice changes only the page. A button inside it, or an entry of a menu, is judged by its words.
    if (choice && !(inner && inner.matches('a[href]'))) {
      const real = inner && inner !== choice && composedClosest(inner, choices) === choice;
      const judged = real ? inner : choice.matches('[role^="menuitem"]') ? choice : null;
      return judged && says(judged) ? {why: 'says_so', control: label(judged).slice(0, 80), amounts: amountsBy(judged)} : null;
    }
    const link = !button && composedClosest(target, 'a[href]');
    const leaves = !!link && ['http:', 'https:'].includes(link.protocol) && link.href.split('#')[0] !== location.href.split('#')[0];
    const text = !button && !link && textAround(target);
    const control = button || link || text || target;
    const result = (why, more={}) => ({why, control: label(control).slice(0, 80), amounts: amountsBy(control), ...more});
    if (!link && cookieNotice(control)) return null;
    // Asking for a page is harmless, but its click handler may do more. The caller opens the address instead.
    if (leaves) {
      const acting = acts.test(spaced(link.pathname + link.search));
      if (link.matches('[data-method]:not([data-method="get" i]),[data-turbo-method]:not([data-turbo-method="get" i])'))
        return result('last_step_link', {href: link.href});
      if (!says(control) && !acting && !finishes(control)) return null;
      return result(acting || finishes(control) || checkout() ? 'last_step_link' : 'link', {href: link.href});
    }
    if (button && !sends && closesSignIn(button) && !asksToCommit(button) && !checkout()) return null;
    if (sends && sendsOneSearch(button) && !asksToCommit(button) && !checkout()) return null;
    if (says(control) || sends && named.test((button.form.getAttribute('action') || '').toLowerCase()))
      return result('says_so', leadsToCart(control) ? {leads_to_cart: true} : onlySends(control) ? {only_sends: true, ...(repeats(control) ? {repeats: true} : {})} : {});
    if (asksToCommit(control)) return result('dialog_says_so');
    if (searches(control)) return null;
    // A form that sends without any field to fill in is an action, not a question to the site.
    // A button that opens a calendar or a list to choose from is such a field too, as long as no price is shown yet.
    // With a price, the same buttons only change what the next press would book.
    const asksForPrices = () => !(button.form.innerText || '').normalize('NFKC').match(money);
    if (sends && (button.getAttribute('formmethod') || methodOf(button.form)).toLowerCase() === 'post'
        && !partsOf(button.form).some(el => el.getClientRects().length
          && (!['submit', 'button', 'image', 'reset', 'fieldset'].includes(el.type)
            || el !== button && el.type === 'button' && el.matches('[aria-haspopup="dialog" i],[aria-haspopup="listbox" i],[aria-haspopup="grid" i]') && asksForPrices()))) return result('sends_a_form');
    if (!sends && control.matches('[aria-expanded],[aria-haspopup]')) return null;
    if (checkout()) return result('checkout_page');
    // A picture without any words, or a component that hides what is inside.
    if (!wordsOn(control).length && (button || link || text || control.tagName === 'CANVAS'
        || control.tagName.includes('-') && !control.shadowRoot)) return result('no_words');
    if ((button || link || text) && unknownLanguage(control)) return result('unknown_language');
    return null;
  };
  // Enter in a field presses the form's own button.
  const mayCommitByEnter = field => {
    if (!field?.matches || composedClosest(field, buttonParts) || !field.matches('input,select,textarea') && !field.isContentEditable)
      return mayCommit(field);
    const button = field.form && partsOf(field.form).find(el => ['submit', 'image'].includes((el.type || '').toLowerCase()));
    const found = button && mayCommit(button);
    if (found?.why === 'says_so') return found;
    if (field.matches('[role="combobox"],[aria-autocomplete]')) return null;
    // Many chats and comment boxes send with Enter.
    if (!field.matches('input,select') && !searches(field)) return {why: 'may_send_text', control: label(field).slice(0, 80)};
    if (button) return found;
    const asks = [field.getAttribute('aria-label'), field.placeholder, field.name, field.id, ...[...field.labels || []].map(part => part.innerText)];
    const message = messageField.test(asks.join(' '));
    return !searches(field) && (message || checkout()) ? {why: message ? 'may_send_text' : 'checkout_page', control: label(field).slice(0, 80)} : null;
  };
  // Choices, menus and links to another page do not send the details that are filled in.
  const sendsNothing = target => {
    if (!target?.matches) return true;
    const button = composedClosest(target, buttonParts);
    if (button?.form && ['submit', 'image'].includes((button.type || '').toLowerCase())) return false;
    if (!button && composedClosest(target, 'input,select,textarea,option,label')) return true;
    if (composedClosest(target, """ + json.dumps(",".join(f'[role="{role}"]' for role in CHOICE_ROLES)) + """)
        || (button || textAround(target) || target).matches('[aria-expanded],[aria-haspopup]')) return true;
    const link = !button && composedClosest(target, 'a[href]');
    return !!link && ['http:', 'https:'].includes(link.protocol) && link.href.split('#')[0] !== location.href.split('#')[0];
  };
"""


# Opening these ends the sign-in or changes the basket.
_CHANGING_ADDRESS = r"[/?&=](?:log-?(?:out|off)|sign-?(?:out|off)|re-?order|add-?to-?(?:cart|basket|bag))(?:\.[a-z]+)?(?=$|[/?&=])"
# On a signed-in page these can change what is stored there. In a search, "return" is only the date of the way back.
_EDITING_ADDRESS = r"[/?&=](?:remove|update|edit|return)(?:\.[a-z]+)?(?=$|[/?&=])"
_ACTING_WORD = re.compile(r"(?<!\w)(?:" + _LAST_WORDS + r")(?!\w)|" + _LAST_ATTACHED, re.I)


def readable_address(url: str) -> str:
    """The address as a person would read it, so an encoded word cannot hide."""
    for _ in range(3):
        if (decoded := unquote(url)) == url:
            break
        url = decoded
    return url


def acting_words(text: str) -> bool:
    """Whether the text of a link names a last step, such as cancelling."""
    return bool(_ACTING_WORD.search(text))


def spaced_name(text: str) -> str:
    """An address or a name in small letters, with "-" between its words."""
    return re.sub(r"([a-z0-9])([A-Z])", r"\1-\2", readable_address(text)).lower().replace("_", "-")


def starts_purchase(url: str) -> bool:
    """Whether the address itself says that it buys, orders, pays or confirms. A cart can also delete an item."""
    return any(found.group().strip("/?&=") != "delete" for found in re.finditer(_ACTING_ADDRESS, spaced_name(url)))


def acting_address(url: str, *, own_page: bool = False) -> bool:
    """Whether opening this address can do something by itself. The only place that decides this.

    A page that was already open in a browser task may be opened again unless it belongs to a basket or checkout. For
    one of the person's own signed-in pages (`own_page`), any word for a last step in the address counts too, but a
    page about payments or bills is what they may want to read.
    """
    parts = urlsplit(spaced_name(url))
    address = parts.path + (f"?{parts.query}" if parts.query else "") + (f"/{parts.fragment}" if parts.fragment else "")
    if re.search(_ACTING_ADDRESS, address) or re.search(_CHANGING_ADDRESS, address):
        return True
    if not own_page:
        # A page application can name its place behind the "#", with or without a slash.
        return any(re.search(_CHECKOUT_PATH, place) for place in (parts.path, "/" + parts.fragment.lstrip("!/")))
    return bool(re.search(_EDITING_ADDRESS, address)) or any(
        acting_words(word) for word in re.split(r"[/\-._?&=+\s]+", address) if word)


# Where a text or a field stands on the page, and what it says there. The person's card names such places.
PLACES = """
  const plain = text => (text || '').normalize('NFKC').replace(/\\s+/g, ' ').trim();
  const placeOf = el => {
    const steps = [];
    for (let node = el; node && node !== document.documentElement; ) {
      const inside = node.parentNode, same = [...inside.children].filter(other => other.localName === node.localName);
      steps.unshift(node.localName + ':' + same.indexOf(node));
      if (inside instanceof ShadowRoot) { steps.unshift('^'); node = inside.host; } else node = inside;
    }
    return steps.join('/');
  };
  const elementAt = place => {
    let at = document.documentElement;
    for (const step of place.split('/')) {
      if (step === '^') { at = at.shadowRoot; if (!at) return null; continue; }
      const [name, index] = step.split(/:(?=\\d+$)/);
      at = [...at.children].filter(other => other.localName === name)[Number(index)];
      if (!at) return null;
    }
    return at.nodeType === 1 ? at : null;
  };
  const seenNow = el => el.getClientRects().length > 0 && (!el.checkVisibility || el.checkVisibility({opacityProperty: true, visibilityProperty: true}));
  const nameOf = el => plain(el.getAttribute('aria-label') || (el.getAttribute('aria-labelledby') || '').split(/\\s+/).filter(Boolean)
      .map(id => el.getRootNode().getElementById?.(id)?.innerText || '').join(' ') || [...el.labels || []].map(part => part.innerText).join(' ')
      || el.closest('label')?.innerText || el.innerText || '');
  // Of several choices, such as addresses, only one counts. Null if this belongs to no choice.
  const choiceParts = 'input[type="radio" i],[role="radio"],[role="menuitemradio"],[role="option"][aria-selected]';
  const chosen = el => el.matches('input') ? el.checked : (el.getAttribute('aria-checked') ?? el.getAttribute('aria-selected')) === 'true';
  const choiceOf = el => {
    const own = composedClosest(el, choiceParts) || composedClosest(el, 'label')?.control;
    return own?.matches(choiceParts) ? chosen(own) : null;
  };
  const crossedOut = el => {
    for (let node = el; node; node = composedParent(node)) {
      const style = getComputedStyle(node);
      if (style.textDecorationLine.includes('line-through')) return true;
      // The line of an outer element isn't drawn through these.
      if (style.display.startsWith('inline-') || style.float !== 'none' || ['absolute', 'fixed'].includes(style.position)) return false;
    }
    return false;
  };
  // An old price that is crossed out beside the real one says nothing about this order, but the rest of that line does.
  const withoutStruck = el => {
    const texts = document.createTreeWalker(el, NodeFilter.SHOW_TEXT), blockOf = node => {
      while (node !== el && ['inline', 'contents'].includes(getComputedStyle(node).display)) node = node.parentElement; return node; };
    let said = '', last = null, struck = false;
    while (texts.nextNode()) {
      const parent = texts.currentNode.parentElement, words = texts.currentNode.data;
      if (parent.closest('script,style,noscript,template,select,option,textarea') || !seenNow(parent)) continue;
      if (words.trim() && crossedOut(parent)) { struck = true; said += ' '; continue; }
      said += (last && last !== blockOf(parent) ? ' ' : '') + words;
      last = blockOf(parent);
    }
    return struck ? plain(said) : null;
  };
  const textAt = el => {
    if (!el || !seenNow(el)) return null;
    if (el.matches('select')) return plain([...el.selectedOptions].map(option => option.text).join(', '));
    if (el.matches('input[type="radio" i]')) return el.checked ? nameOf(el) : null;
    if (el.matches('input,textarea')) return plain(el.value);
    return withoutStruck(el) || plain(el.innerText);  // Struck as a whole, it keeps its words and is marked.
  };
"""


def order_page_script(control: str | None, *, element: bool = False) -> str:
    """What the last page of an order shows, and its buttons with this name as the guard judges them.
    Without a name, every button whose own words or dialog say that it orders.

    With `element`, the button itself, if there is exactly one.
    """
    return "(() => {" + _JUDGE + PLACES + """
      const control = """ + json.dumps(control) + """, most = 800;
      const buttons = controlNodes(document, buttonParts).filter(el => visiblePopup(el)
              && (control === null ? ['says_so', 'dialog_says_so'].includes(mayCommit(el)?.why) : label(el).slice(0, 80) === control))
          .filter((el, _, all) => !all.some(other => other !== el && other.contains(el)));
      if (""" + json.dumps(element) + """) return buttons.length === 1 ? buttons[0] : null;
      const inside = [document.body, ...controlNodes(document.body, '*').map(el => el.shadowRoot).filter(Boolean)];
      const blocks = new Set();
      for (const root of inside) {
        const texts = document.createTreeWalker(root, NodeFilter.SHOW_TEXT);
        while (texts.nextNode()) {
          let block = texts.currentNode.parentElement;
          if (!block || !texts.currentNode.data.trim() || block.closest('script,style,noscript,template,select,option,textarea')) continue;
          while (['inline', 'contents'].includes(getComputedStyle(block).display) && block.parentElement) block = block.parentElement;
          if (seenNow(block)) blocks.add(block);
        }
      }
      const struck = el => withoutStruck(el) === '';
      const rows = [...blocks].map(el => ({place: placeOf(el), text: textAt(el), ...(struck(el) ? {struck: true} : {}),
          ...(choiceOf(el) === null ? {} : {chosen: choiceOf(el)})}));
      for (const el of controlNodes(document, 'input,select,textarea')) {
        if (composedClosest(el, privateOrHidden) || el.matches('[type="checkbox" i],[type="submit" i],[type="button" i],[type="image" i],[type="reset" i]')) continue;
        if (/card-?_?number|cvv|cvc/i.test([el.name, el.id].join(' '))) continue;  // Never on a card or in a record.
        rows.push({place: placeOf(el), text: textAt(el), label: nameOf(el).slice(0, 200)});
      }
      const said = rows.filter(row => row.text);
      // Everything that is said about a box or choice, for the eye and for screen readers. One of them alone can leave something out.
      const boxText = el => {
        const byId = name => (el.getAttribute(name) || '').split(/\\s+/).filter(Boolean).map(id => el.getRootNode().getElementById?.(id)?.innerText);
        const all = [el.getAttribute('aria-label'), ...byId('aria-labelledby'), ...[...el.labels || []].map(part => part.innerText),
            el.closest('label')?.innerText, el.innerText, ...byId('aria-describedby')].map(plain).filter(Boolean);
        return all.filter((text, at) => !all.some((other, place) => other.includes(text) && (other !== text || place < at))).join(' / ');
      };
      const boxes = controlNodes(document, 'input[type="checkbox" i],[role="checkbox"],[role="switch"]')
          .filter(el => seenNow(el) || [...el.labels || []].some(seenNow))
          .map(el => ({place: placeOf(el), text: boxText(el).slice(0, 2000), cut: boxText(el).length > 2000,
            links: [...new Set([el, ...el.labels || [], el.closest('label')].filter(Boolean).flatMap(part => [...part.querySelectorAll('a[href]')]))]
                .map(link => ({text: plain(link.innerText), url: link.href})),
            required: !!el.required || el.getAttribute('aria-required') === 'true',
            checked: el.matches('input') ? el.checked : el.getAttribute('aria-checked') === 'true'}));
      // Every choice of the page with its state, also those that no text on the card names. What can't be read is null.
      const byState = (el, ...names) => ({true: true, false: false})[names.map(name => el.getAttribute(name)).find(value => value !== null)] ?? null;
      const groupOf = el => {
        const group = composedClosest(el.parentElement, 'fieldset,[role="radiogroup"],[role="listbox"],[role="group"]');
        if (!group) return '';
        const named = plain(group.getAttribute('aria-label')) || plain((group.getAttribute('aria-labelledby') || '').split(/\\s+/).filter(Boolean)
            .map(id => group.getRootNode().getElementById?.(id)?.innerText || '').join(' '));
        return (named || plain(group.querySelector(':scope > legend')?.innerText)).slice(0, 200);
      };
      const shows = el => seenNow(el) || [...el.labels || []].some(seenNow);
      // What nobody can see but the form sends has only its technical name.
      const wordsOf = el => (boxText(el) || (shows(el) || !el.matches('input') ? '' : plain([el.name, el.value].join(' ')))).slice(0, 300);
      const choices = [
          ...controlNodes(document, choiceParts + ',[role="menuitemcheckbox"],[aria-pressed]').filter(el => !el.matches('[role="checkbox"],[role="switch"],[type="checkbox" i]'))
              .map(el => ({place: placeOf(el), text: wordsOf(el), group: groupOf(el), seen: shows(el),
                selected: el.matches('input[type="radio" i]') ? el.checked : byState(el, 'aria-checked', 'aria-selected', 'aria-pressed')})),
          // A box of the shop's own making can leave out whether it is ticked.
          ...controlNodes(document, '[role="checkbox"],[role="switch"]').filter(el => !el.matches('input') && byState(el, 'aria-checked') === null)
              .map(el => ({place: placeOf(el), text: boxText(el).slice(0, 300), group: groupOf(el), seen: shows(el), selected: null})),
          ...controlNodes(document, 'input[type="checkbox" i]').filter(el => el.checked && !shows(el))
              .map(el => ({place: placeOf(el), text: wordsOf(el), group: groupOf(el), seen: false, selected: true})),
          // Also a hidden list counts, because the form sends its value. Shops often draw their own above it.
          ...controlNodes(document, 'select').flatMap(el => [...el.selectedOptions].map(option => (
              {place: placeOf(el), text: plain(option.text).slice(0, 300), group: (nameOf(el) || groupOf(el)).slice(0, 200), seen: shows(el), selected: true})))];
      return {choices, places: said.filter(row => row.text.length <= 1000).slice(0, most), boxes,
              // Empty fields, and the texts that stand in the same form, window or part of the page as each button.
              empty: controlNodes(document, 'input,textarea').filter(el => !el.value && seenNow(el)
                  && !['checkbox', 'radio', 'submit', 'button', 'image', 'reset'].includes(el.type))
                  .map(el => ({place: placeOf(el), label: nameOf(el).slice(0, 200)})),
              last: buttons.map(el => { const box = composedClosest(el, ownParts) || partAround(el), found = mayCommit(el) || {}; return {
                why: found.why || null, control: label(el).slice(0, 80), amounts: found.amounts || [], place: placeOf(el), places: [...blocks].filter(block => within(box, block)).map(placeOf)}; }),
              truncated: said.length > most || said.some(row => row.text.length > 1000),
              buttons: buttons.map(el => { const found = mayCommit(el) || {}; return {
                why: found.why || null, control: label(el).slice(0, 80), amounts: found.amounts || []}; })};
    })()"""


def judge_script() -> str:
    """A function that says why a press of this element needs a yes, or null."""
    return "el => {" + _JUDGE + " return mayCommit(el); }"


def pays_here_script() -> str:
    """Whether this page or frame shows payment fields, filled personal details, a stored card or an order with one click."""
    return "() => {" + _JUDGE + """
      const oneClick = /(?:^|[^\\p{L}\\p{N}])(?:one|1)[ -]?click(?:[^\\p{L}\\p{N}]|$)/iu;
      return paysHere() || controlNodes(document, buttonParts).some(el => el.getClientRects().length
          && [...wordsOn(el), namesOf(el)].some(text => oneClick.test(text)));
    }"""


def link_script(address: str) -> str:
    """Why opening this address through its link on the page needs a yes, or null."""
    return "(() => {" + _JUDGE + """
      const found = controlNodes(document, 'a[href]').filter(el => el.href === """ + json.dumps(address) + """).map(mayCommit);
      return found.find(row => row && row.why !== 'link') || null;
    })()"""


def arm_script(*, allowed: bool = False, script: bool = False, confirmed: Mapping | None = None, details: bool = False,
               held_url: str | None = None, new_page: bool = False, view: bool = False,
               to_cart: Mapping | None = None, single: bool = False, between: Mapping | None = None,
               watched: int = 0) -> str:
    """Watch the next press on this page. With `script`, only events and requests that the given script makes.

    A yes (`allowed`) covers only the press that was held before (`confirmed`): the same site and words, and no
    price that was not there. If several buttons have these words, the text of its row has to be the same. With `details`, the page holds personal details, so every button counts.
    `held_url` is the page of a held press, which a script cannot act on. With `new_page`, this runs in a page that
    replaces the watched one, where no yes counts. With `view`, a saved recipe shows another part of the page. Until
    this page is left, its forms, other links, new windows and requests that send are stopped. A GET request and an
    open WebSocket are not. With `to_cart`, one click may go to that held control, as cart_press.py decided. It needs
    the same words and no new price, and it covers the form this button sends, but no key and no other control.
    If `confirmed` has `shown`, a list of places on the page with their text, each must still read the same. With
    `single`, the yes covers one click and the form that this click sends. The terms are compared again at the click
    itself, and until the watch ends every later press is held, also one that the page makes. What was held once stays
    held. With `whole` in `confirmed`, a press that the browser tools make by script counts there like a real one.
    With `watched`, the watch stays that many seconds for the next press of the same yes, and only such a watch is `live`. `between` is what one yes for a whole booking covers, as booking_yes.py keeps it. Then the last button is still held.
    Only a button passes that is held for no other reason than its checkout page or the filled details, without a price,
    words that agree or a frame, and only while its `shown` places read the same.
    `touched` in the verdict says that a part of the press reached the page, which may be enough for some shops.
    """
    shown = bool(between or allowed and confirmed and confirmed.get("shown"))
    return "(() => {" + _JUDGE + PLACES + """
      const single = """ + json.dumps(single) + """;
      const only = """ + json.dumps(script) + """, newPage = """ + json.dumps(new_page) + """, view = """ + json.dumps(view) + """;
      const toCart = """ + json.dumps(dict(to_cart) if to_cart else None) + """;
      const between = """ + json.dumps({key: between[key] for key in ("url", "shown", "place")} if between else None) + """;
      const agrees = new RegExp(""" + json.dumps(_AGREE) + """, 'iu');
      let leading = null, onTheWay = null;
      if (newPage && window.top !== window) return;
      const known = """ + json.dumps(dict(confirmed) if allowed and confirmed else None) + """, heldUrl = """ + json.dumps(held_url) + """;
      const details = """ + json.dumps(details) + """, here = location.href.split('#')[0];
      if (only && !newPage) {
        if (heldUrl && heldUrl.split('#')[0] === here) return {armed: false, refused: 'held_page'};
        if (checkout()) return {armed: false, refused: 'checkout_page'};
      }
      const key = Symbol.for('nullion.press');
      window[key]?.off();
      // Under one yes for a whole booking, the next press has to know what the page did by itself since this one.
      const watched = """ + json.dumps(watched) + """ * 1000;
      const state = window[key] = {live: watched > 0, held: null, used: false, stepped: false, touched: false, unsent: false, changed: false, reached: null, newPage, settled: false, off: null, settle: null};
      const restore = [];
      // Whether a script changed what the page shows, or what is filled in.
      const filled = () => JSON.stringify([...document.querySelectorAll('input,select,textarea')].map(el => [el.value, el.checked]));
      const before = only && !newPage ? filled() : '';
      const seenChanges = only && !newPage ? new MutationObserver(records => { state.changed ||= records.length > 0; }) : null;
      seenChanges?.observe(document, {subtree: true, childList: true, characterData: true, attributes: true});
      state.finish = () => {
        if (!seenChanges) return;
        state.changed ||= seenChanges.takeRecords().length > 0 || filled() !== before;
        seenChanges.disconnect();
      };
      let openURL = '';
      try { openURL = new URL(known?.url || '').origin; } catch {}
      const sameText = rows => rows.every(row => {
        const text = textAt(elementAt(row.place));
        return (row.clocks ? text?.replace(/\\d{1,2}:\\d{2}(?::\\d{2})?/g, (clock => value => row.clocks.includes(clock++) ? '0:00' : value)(0)) : text) === row.text;
      });
      const justAStep = (found, event, at) => {
        try { return !!between && passes(found, event, at); } catch { return false; }
      };
      const passes = (found, event, at) => {
        const button = composedClosest(at, buttonParts);
        if (state.held || !button || event.type === 'keydown' || !['checkout_page', 'filled_details'].includes(found?.why)
            || onTheWay && onTheWay !== button || new URL(between.url).origin !== location.origin
            || button.form && ['submit', 'image'].includes(button.type) && button.form === elementAt(between.place)?.form
            || !wordsOn(button).length || unknownLanguage(button) || wordsOn(button).some(text => agrees.test(text)) || pricesIn(button)
            || !(found.amounts || []).every(text => between.shown.some(row => row.text.replace(/\\s/g, '').includes(text)))
            || !sameText(between.shown)) return false;
        onTheWay = button;
        state.stepped = true;
        return true;
      };
      const ours = event => !!event && (event.isTrusted || !!known?.whole);
      // Several buttons can carry the same words, such as one for each time. Then the text of its row tells which one was meant.
      // A place alone does not: once a row is gone, the next one stands there.
      const sameWords = words => controlNodes(document, buttonParts + ',a[href]').filter((el, _, all) => visiblePopup(el)
          && label(el).slice(0, 80) === words && !all.some(other => other !== el && other.contains(el)));
      const rowsAround = (button, others) => {
        const rows = [];
        for (let box = composedParent(button); box && !others.some(other => within(box, other)); box = composedParent(box))
          if (box.nodeType === 1) rows.push(plain(box.innerText));
        return rows;
      };
      const rowOf = (button, words) => {
        const same = sameWords(words);
        if (same.length < 2) return null;
        const rowAt = el => rowsAround(el, same.filter(other => other !== el && !el.contains(other) && !other.contains(el))).at(-1) || '';
        const text = rowAt(button), alone = text && text !== plain(words) && text.length <= 1000
            && same.filter(el => rowAt(el) === text).length === 1;
        return {text: alone ? text : '', count: same.length};
      };
      // A yes for one of several buttons. Without a text of its own, its place and their number have to be the same.
      const sameRow = (found, button) => {
        const same = sameWords(known.control || ''), others = same.filter(el => el !== button && !el.contains(button) && !button.contains(el));
        if (!known.row) return same.length < 2;
        if (!known.row.text) return found.place === known.place && same.length === known.row.count;
        return rowsAround(button, others).includes(known.row.text)
            && !others.some(el => rowsAround(el, same.filter(other => other !== el)).includes(known.row.text));
      };
      const sameTerms = (found, button) => { try { return coveredBy(found, button); } catch { return false; } };
      const coveredBy = (found, button) => !!known && openURL === location.origin && (found.control || '') === (known.control || '')
          && (known.whole ? found.place === known.place : !known.place || sameRow(found, button))
          && (found.amounts || []).every(text => (known.amounts || []).includes(text))
          && """ + ("(!known.shown || sameText(known.shown))" if shown else "true") + """;
      const hold = (found, stop, event, control) => {
        if (single && state.held && !pressed) { stop?.(); return true; }
        if (!found || state.used && !found.again) return false;
        // A press has several events. For a single one, only its click uses up the yes, and only a real one.
        if (!found.again && sameTerms(found, control) && (!single || ours(event))) {
          state.used = !single || event.type === 'click';
          return false;
        }
        state.held ||= {...found, url: location.href};
        stop?.();
        return true;
      };
      // The page goes on with its own work while a script runs. Only what the script itself starts counts.
      const fromScript = (skip, unknown) => {
        const limit = Error.stackTraceLimit, at = {};
        try { Error.stackTraceLimit = 200; Error.captureStackTrace(at, skip); } finally { Error.stackTraceLimit = limit; }
        const lines = String(at.stack || '').split('\\n').slice(1);
        const page = lines.filter(line => /(?:https?|blob|file|data|about|[a-z]+-extension):/.test(line));
        return lines.some(line => /<anonymous>:\\d+/.test(line) && !page.includes(line)) || !page.length && unknown;
      };
      let harmless = null;
      // Where a press began and where it was let go, each with everything around it, once it was judged harmless.
      let began = [], ended = null;
      // A payment button can be a page of its own inside this one, which this watch cannot see into.
      // Its frame lets the press through to this page, where it is held.
      const inFrameTerms = frame => ({why: 'frame', control: (frame.title || frame.name || '').slice(0, 80), amounts: amountsBy(frame)});
      const frames = only ? [] : controlNodes(document, 'iframe').filter(el => el.getClientRects().length
          && !(known?.why === 'frame' && sameTerms(inFrameTerms(el))));
      for (const frame of frames) {
        const own = [frame.style.getPropertyValue('pointer-events'), frame.style.getPropertyPriority('pointer-events')];
        frame.style.setProperty('pointer-events', 'none', 'important');
        restore.push(() => frame.style.setProperty('pointer-events', ...own));
      }
      const inFrame = event => event.isTrusted && frames.find(frame => {
        const box = frame.getBoundingClientRect();
        return event.clientX >= box.left && event.clientX <= box.right && event.clientY >= box.top && event.clientY <= box.bottom;
      });
      // An address can act too, and it can lead back to this page. Showing another view needs neither a link nor a form.
      const leaves = (event, at) => event.type === 'submit'
          || event.type === 'click' && (link => link && link.protocol !== 'javascript:' && link.href.split('#')[0] !== here)(composedClosest(at, 'a[href]'));
      // After the one click of `single`: what the page does while that click runs, and the form of its button, belong to it.
      // Another real press never does, however busy the page is.
      let pressed = null, running = false;
      const again = (event, at) => single && pressed && (event.isTrusted && event.type !== 'submit' || !running
          && !(event.type === 'submit' && pressed.form && event.target === pressed.form));
      const watch = event => {
        // requestSubmit() makes a trusted event. After the script, such an event can be the person's own.
        if (only && event.isTrusted && (event.type !== 'submit' || state.settled)) return;
        if (only && !fromScript(watch, !event.isTrusted)) return;
        if (only) state.changed = true;
        // Playwright can lose the receipt of a press. This says whether the page got it.
        if (event.isTrusted && event.type !== 'submit')
            state.reached = ['click', 'keydown'].includes(event.type) ? 'whole' : state.reached || 'part';
        const target = event.composedPath().find(node => node.nodeType === 1);
        const frame = event.type !== 'keydown' && event.type !== 'submit' && inFrame(event);
        if (frame && (event.target === frame.parentElement || !frame.contains(event.target) && !mayCommit(target)
                      && document.elementsFromPoint(event.clientX, event.clientY)[0]?.contains(frame))) {
          hold(inFrameTerms(frame),
              () => { event.preventDefault(); event.stopImmediatePropagation(); });
          return;
        }
        if (!target || event.type === 'keydown' && !['Enter', ' '].includes(event.key)) return;
        if (event.type === 'keydown' && event.key === ' ' && target.matches('input,textarea,[contenteditable]')
            && !composedClosest(target, buttonParts)) return;
        const at = event.type === 'submit' ? event.submitter || (target instanceof HTMLFormElement ? partsOf(target) : []).find(el => el.type === 'submit') || target : target;
        // If the control opens a layer right away, the press ends on that layer and the click goes to the part of the page
        // around both, often the whole page. Both ends were judged, so the words of that part say nothing new.
        if (!state.held && event.isTrusted && event.type === 'click' && began.indexOf(target) > 0 && ended?.indexOf(target) > 0
            && !composedClosest(target, buttonParts + ',a[href]') && !textAround(target)) return;
        // One press sends several events. Once one is held, the rest of the press is held too.
        let found = again(event, at) ? {why: 'already_pressed', control: label(at).slice(0, 80), again: true}
            : pressed ? null : state.held;
        try {
          found ||= event.type === 'keydown' ? mayCommitByEnter(at) : mayCommit(at)
            || (view && leaves(event, at) ? {why: 'leaves_the_view', control: label(at).slice(0, 80)} : null)
            || (details && !sendsNothing(at) ? {why: 'filled_details', control: label(composedClosest(at, buttonParts) || textAround(at) || at).slice(0, 80), amounts: amountsBy(at)} : null);
        } catch {
          // A page that cannot be judged does not get the press.
          found = {why: 'not_judged', control: ''};
        }
        if (toCart && found?.leads_to_cart && !state.held && event.isTrusted && event.type !== 'keydown'
            && (found.control || '') === (toCart.control || '')
            && (found.amounts || []).every(text => (toCart.amounts || []).includes(text))
            && (leading ||= composedClosest(at, buttonParts + ',a[href]')) === composedClosest(at, buttonParts + ',a[href]')) found = null;
        if (justAStep(found, event, at)) found = null;
        const control = composedClosest(at, buttonParts) || composedClosest(at, 'a[href]') || at;
        if (found && !found.place) {
          // A page where this cannot be read gives a press that no yes for one of several buttons covers.
          try { found.row = rowOf(control, found.control || ''); } catch { found.row = {text: '', count: -1}; }
          try { found.place = placeOf(control); } catch { found.place = 'unknown'; }
        }
        if (!found) harmless = event;
        if (event.isTrusted && ['pointerdown', 'mousedown'].includes(event.type)) {
          if (event.type === 'pointerdown' || !began.includes(target)) began = found ? [] : event.composedPath();
          ended = null;
        }
        if (event.isTrusted && ['pointerup', 'mouseup'].includes(event.type)) ended = found ? null : event.composedPath();
        const held = hold(found, () => { event.preventDefault(); event.stopImmediatePropagation(); }, event, control);
        if (single && !held && event.isTrusted) state.touched = true;
        if (single && !held && state.used && !pressed && ours(event) && event.type === 'click') {
          pressed = composedClosest(at, buttonParts) || at;
          running = true;
          setTimeout(() => { running = false; }, 0);
        }
      };
      const events = ['pointerdown', 'mousedown', 'pointerup', 'mouseup', 'touchstart', 'touchend', 'click', 'submit', 'keydown'];
      for (const name of events) window.addEventListener(name, watch, {capture: true, passive: false});
      const replace = (owner, name, make) => {
        const original = owner?.[name];
        if (typeof original !== 'function') return;
        const made = make(original);
        owner[name] = made;
        restore.push(() => { if (owner[name] === made) owner[name] = original; });
      };
      if (only || view) {
        // submit() sends without an event, and a request needs no control at all.
        replace(HTMLFormElement.prototype, 'submit', original => function submit() {
          if (!view && !fromScript(submit, true)) return original.call(this);
          const button = partsOf(this).find(el => el.type === 'submit') || this;
          if (!hold(mayCommit(button) || (view || methodOf(this) === 'post' && !searches(this) ? {why: 'sends_a_form', control: ''} : null)))
            return original.call(this);
        });
        const reads = method => ['GET', 'HEAD', 'OPTIONS'].includes(String(method || 'GET').toUpperCase());
        // What the page sends by itself, or after a harmless press of the script, goes on.
        // A press that only shows another view never sends, however the page starts it.
        const unsent = skip => (view || fromScript(skip, true) && !(harmless && window.event === harmless)) && (state.unsent = true);
        if (view) replace(window, 'open', () => function open() { hold({why: 'leaves_the_view', control: ''}); return null; });
        replace(window, 'fetch', original => function send(input, init) {
          if (only && fromScript(send, false)) state.changed = true;
          if (!reads(init?.method || input?.method) && unsent(send)) return Promise.reject(new Error('Held for confirmation'));
          return original.apply(this, arguments);
        });
        replace(XMLHttpRequest.prototype, 'open', original => function open(method) {
          if (only && fromScript(open, false)) state.changed = true;
          if (!reads(method) && unsent(open)) throw new Error('Held for confirmation');
          return original.apply(this, arguments);
        });
        replace(navigator, 'sendBeacon', original => function beacon() { return unsent(beacon) ? false : original.apply(this, arguments); });
      }
      // The page's own requests go on once the script is done. Its later clicks stay watched until the next press.
      // Ten seconds later the page is as before, so that a person's own use of it is never held.
      // A saved view is only read, so its watch stays: a page can repeat a refused request much later.
      state.settle = () => {
        state.settled = true;
        if (view) return;
        while (restore.length > (only ? 1 : 0)) restore.pop()();
        setTimeout(() => state.off(), watched || 10000);
      };
      state.off = () => {
        state.live = false;
        for (const name of events) window.removeEventListener(name, watch, {capture: true});
        while (restore.length) restore.pop()();
      };
      // A press can try for several seconds. The verdict normally ends the watch right after it.
      if (newPage && !view) setTimeout(() => state.off(), """ + json.dumps(watched * 1000 or 60000) + """);
      return {armed: true, url: location.href};
    })()"""


def saved_form_script(url: str, fields: Mapping) -> str:
    """Judge a form that the operator saved with a job. Filling a cart is not a purchase, so a cart alone is fine."""
    return "(() => {" + _JUDGE + """
      // Every form address may say "submit".
      const url = new URL(""" + json.dumps(url) + """, location.href), fields = """ + json.dumps(dict(fields)) + """;
      const address = spaced(url.pathname + url.search).replace(/submit/g, '');
      const past_cart = /(?:^|[/._-])(?:checkout|payment|billing|review-?order)(?:$|[/._-])/;
      if (acts.test(address) || past_cart.test(address) || named.test(address)) return {held: 'address'};
      if (Object.entries(fields).some(([name, value]) => named.test(spaced(name)) || named.test(spaced(String(value)))
          || [name, String(value)].some(text => spaced(text) !== 'submit' && acts.test('/' + spaced(text)))
          || value && detailTokens.test(name.toLowerCase()))) return {held: 'fields'};
      if (past_cart.test(spaced(location.pathname)) || paysHere()) return {held: 'checkout_page'};
      // Without an address of its own, a form sends to the page itself. A short one follows the page's base address.
      const sendsTo = form => form.getAttribute('action') ? new URL(form.getAttribute('action'), document.baseURI) : location;
      const buttons = [...document.forms].filter(form => sendsTo(form).pathname === url.pathname)
          .flatMap(form => partsOf(form).filter(el => ['submit', 'image'].includes(el.type)));
      return {held: buttons.some(el => says(el)) ? 'says_so' : null};
    })()"""


def verdict_script(*, keep: bool = False) -> str:
    """What the watch saw. `gone` means that another page replaced it meanwhile."""
    return """(() => {
      const state = window[Symbol.for('nullion.press')];
      if (!state) return {gone: true};
      state.finish();
      """ + ("state.settle();" if keep else "state.off();") + """
      // A press inside a frame shows only as focus.
      return {held: state.held, unsent: state.unsent, reached: state.reached, gone: state.newPage,
              changed: state.changed, url: location.href, passed: state.used, stepped: state.stepped, touched: state.touched, used: state.used || document.activeElement?.tagName === 'IFRAME'};
    })()"""


def presses_left_note(tool_results) -> str:
    """What a job left to the person, from its tool results. Empty if nothing was held."""
    controls = []
    for row in tool_results or ():
        output = row.get("output") if isinstance(row, Mapping) else getattr(row, "output", None)
        if not isinstance(output, Mapping):
            continue
        worker = output.get("press_left_to_person")
        held = list(worker.get("controls") or ()) if isinstance(worker, Mapping) else []
        if output.get("reason") == "press_left_to_person":
            held.append(output)
        for press in held:
            if isinstance(press, Mapping):
                # The page wrote this name, so it is shown short and as plain text.
                name = re.sub(r"[^\w\s.,-]", "", str(press.get("control") or "")).strip()[:60]
                site = urlsplit(str(press.get("page_url") or "")).hostname or "a website"
                controls.append(f"“{name}” on {site}" if name else f"a button on {site}")
    if not controls:
        return ""
    return ("Not done: I didn’t press " + ", ".join(list(dict.fromkeys(controls))[:4]) + ", because it could buy, book, pay, "
            "cancel or send something. A job never does that. Ask me in the chat, and I’ll show you a card first.")
