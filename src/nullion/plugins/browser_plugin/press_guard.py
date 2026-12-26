"""Hold back a press that could buy, book, pay, cancel or send before the person confirmed it.

This is a safety check on the page, not a reading of the request. It judges the control that really gets the
event, however it was addressed: by id, selector, name, key or script. The browser tools and the separate
browser worker both use it. When in doubt it holds the press.
"""
from __future__ import annotations

import json
import re
from collections.abc import Mapping
from urllib.parse import urlsplit

from nullion.plugins.browser_plugin.browser_observation import CHOICE_ROLES, CONTROL_DOM

# Whole words or stems on a button. A language outside COVERED always counts as doubt.
_SPACED = "|".join((
    # English
    r"buy", r"purchase", r"order(?! by| history| status)", r"(?<!check )pay", r"payment", r"book", r"booking",
    r"reserve", r"reservation", r"confirm", r"cancel", r"subscribe", r"unsubscribe", r"send", r"submit",
    r"donate", r"bid", r"rent now", r"complete", r"finish", r"delete", r"enrol+", r"1-click", r"one-click", r"get tickets?",
    r"paypal", r"venmo", r"klarna", r"pre-?order", r"re-?order", r"rebook", r"(?<!(?:view|see|show|full|my|the) )schedule",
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
    r"köp\w*", r"kjøp\w*", r"køb\w*", r"beställ\w*", r"bestill\w*", r"bestil\w*", r"betala\w*", r"bok(?:a|ning)", r"book?",
    r"bekräft\w*", r"bekreft\w*", r"bekræft\w*", r"avbok\w*", r"avbest\w*", r"afbest\w*", r"skicka", r"osta", r"tilaa\w*", r"maksa\w*", r"varaa\w*", r"vahvista\w*", r"peru\w*", r"lähetä",
    # Turkish, Indonesian, Malay, Vietnamese
    r"satın al\w*", r"sipariş\w*", r"öde\w*", r"rezervasyon\w*", r"onayla\w*", r"iptal\w*", r"gönder\w*", r"beli", r"bayar", r"pesan", r"konfirmasi", r"batalkan", r"kirim",
    r"tempah", r"sahkan", r"batal", r"hantar", r"mua", r"đặt\w*", r"thanh toán", r"xác nhận", r"hủy", r"huỷ", r"gửi",
    # Greek, Russian, Ukrainian, Bulgarian
    r"αγορ\w*", r"παραγγελ\w*", r"πληρωμ\w*", r"πληρώ\w*", r"κράτηση", r"κρατήσ\w*", r"επιβεβαίωσ\w*", r"ακύρωσ\w*", r"αποστολή",
    r"куп\w*", r"заказ\w*", r"оформ\w*", r"оплат\w*", r"заброн\w*", r"брон\w*", r"подтверд\w*", r"отмен\w*", r"отправ\w*", r"записаться",
    r"замов\w*", r"сплат\w*", r"підтверд\w*", r"скасу\w*", r"надісла\w*", r"поръч\w*", r"плат\w*", r"резерв\w*", r"потвърд\w*", r"отказ\w*", r"изпрат\w*",
))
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

_JUDGE = CONTROL_DOM + """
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
  // A picture can carry the words, and an accessible name can differ from what is shown.
  const wordsOn = el => [el.getAttribute('aria-label'), el.innerText || el.textContent, slotted(el), el.matches('input') ? el.value : '',
      el.getAttribute('title'), el.getAttribute('alt'), ...controlNodes(el, '[aria-label],[alt],[title],title').slice(0, 12)
        .map(part => part.getAttribute('aria-label') || part.getAttribute('alt') || part.getAttribute('title') || part.textContent)]
    .map(text => (text || '').normalize('NFKC').replace(/\\s+/g, ' ').trim()).filter(Boolean);
  const says = (el, list=words) => {
    // A whole result card can be one button. The middle of its long text describes the offer, not the press.
    const shown = wordsOn(el).flatMap(text => text.length <= 80 ? [text] : [text.slice(0, 40), text.slice(-40)]);
    const names = ['id', 'name', 'value', 'formaction', 'data-testid', 'data-test', 'data-action', 'data-qa', 'jsname', 'class']
        .map(name => el.getAttribute(name) || '').join(' ').replace(/([a-z0-9])([A-Z])/g, '$1-$2').toLowerCase().replace(/_/g, '-');
    return shown.some(text => list.test(text)) || named.test(names);
  };
  // The words of a link that finishes something are short. A longer text is the title of a page.
  const finishes = el => wordsOn(el).some(text => {
    const found = lastWords.exec(text), count = text.split(' ').length;
    return !!found && text.length <= 40 && (count <= 3 || count <= 6 && found.index === 0);
  });
  // The prices that a person sees with this control: in its form or dialog, or else in the closest part of the page.
  const amountsBy = el => {
    for (let box = composedClosest(el, 'form,dialog,[role="dialog"],[role="alertdialog"]') || el; box; ) {
      const found = (box.innerText || box.textContent || '').normalize('NFKC').match(money);
      if (found) return [...new Set(found.map(text => text.replace(/\\s/g, '').replace(/[.,'’]+$/, '')))].slice(0, 60);
      box = box.parentElement || box.getRootNode()?.host;
    }
    return [];
  };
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
  const asksToCommit = el => {
    const box = composedClosest(el, 'dialog,[role="dialog"],[role="alertdialog"]');
    return !!box && [box.getAttribute('aria-label'), ...controlNodes(box, 'h1,h2,h3,[role="heading"]').map(part => part.innerText)]
        .some(text => words.test((text || '').normalize('NFKC').slice(0, 120)));
  };
  // Why this press needs a yes, or null. A page that cannot be judged counts as doubt.
  const mayCommit = target => {
    try { return judge(target); } catch { return {why: 'not_judged', control: ''}; }
  };
  const judge = target => {
    if (!target?.matches) return null;
    const button = composedClosest(target, buttonParts);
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
    const control = button || link || target;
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
    if (says(control) || sends && named.test((button.form.getAttribute('action') || '').toLowerCase())) return result('says_so');
    if (asksToCommit(control)) return result('dialog_says_so');
    if (searches(control)) return null;
    // A form that sends without any field to fill in is an action, not a question to the site.
    if (sends && (button.getAttribute('formmethod') || button.form.method).toLowerCase() === 'post'
        && ![...button.form.elements].some(el => el.getClientRects().length
          && !['submit', 'button', 'image', 'reset', 'fieldset'].includes(el.type))) return result('sends_a_form');
    if (!sends && control.matches('[aria-expanded],[aria-haspopup]')) return null;
    if (checkout()) return result('checkout_page');
    // A picture without any words, or a component that hides what is inside.
    if (!wordsOn(control).length && (button || link || control.tagName === 'CANVAS'
        || control.tagName.includes('-') && !control.shadowRoot)) return result('no_words');
    if ((button || link) && unknownLanguage(control)) return result('unknown_language');
    return null;
  };
  // Enter in a field presses the form's own button.
  const mayCommitByEnter = field => {
    if (!field?.matches || composedClosest(field, buttonParts) || !field.matches('input,select,textarea') && !field.isContentEditable)
      return mayCommit(field);
    const button = field.form && [...field.form.elements].find(el => ['submit', 'image'].includes((el.type || '').toLowerCase()));
    const found = button && mayCommit(button);
    if (found?.why === 'says_so') return found;
    if (field.matches('[role="combobox"],[aria-autocomplete]')) return null;
    // Many chats and comment boxes send with Enter.
    if (!field.matches('input,select') && !searches(field)) return {why: 'may_send_text', control: label(field).slice(0, 80)};
    if (button) return found;
    const asks = [field.getAttribute('aria-label'), field.placeholder, field.name, field.id, ...[...field.labels || []].map(part => part.innerText)];
    const message = new RegExp(""" + json.dumps(_MESSAGE_FIELD) + """, 'i').test(asks.join(' '));
    return !searches(field) && (message || checkout()) ? {why: message ? 'may_send_text' : 'checkout_page', control: label(field).slice(0, 80)} : null;
  };
  // Choices, menus and links to another page do not send the details that are filled in.
  const sendsNothing = target => {
    if (!target?.matches) return true;
    const button = composedClosest(target, buttonParts);
    if (button?.form && ['submit', 'image'].includes((button.type || '').toLowerCase())) return false;
    if (!button && composedClosest(target, 'input,select,textarea,option,label')) return true;
    if (composedClosest(target, """ + json.dumps(",".join(f'[role="{role}"]' for role in CHOICE_ROLES)) + """)
        || (button || target).matches('[aria-expanded],[aria-haspopup]')) return true;
    const link = !button && composedClosest(target, 'a[href]');
    return !!link && ['http:', 'https:'].includes(link.protocol) && link.href.split('#')[0] !== location.href.split('#')[0];
  };
"""


def judge_script() -> str:
    """A function that says why a press of this element needs a yes, or null."""
    return "el => {" + _JUDGE + " return mayCommit(el); }"


def link_script(address: str) -> str:
    """Why opening this address through its link on the page needs a yes, or null."""
    return "(() => {" + _JUDGE + """
      const found = controlNodes(document, 'a[href]').filter(el => el.href === """ + json.dumps(address) + """).map(mayCommit);
      return found.find(row => row && row.why !== 'link') || null;
    })()"""


def arm_script(*, allowed: bool = False, script: bool = False, confirmed: Mapping | None = None, details: bool = False,
               held_url: str | None = None, new_page: bool = False) -> str:
    """Watch the next press on this page. With `script`, only events and requests that the given script makes.

    A yes (`allowed`) covers only the press that was held before (`confirmed`): the same site and words, and no
    price that was not there. With `details`, the page holds personal details, so every button counts.
    `held_url` is the page of a held press, which a script cannot act on. With `new_page`, this runs in a page that
    replaces the watched one, where no yes counts.
    """
    return "(() => {" + _JUDGE + """
      const only = """ + json.dumps(script) + """, newPage = """ + json.dumps(new_page) + """;
      if (newPage && window.top !== window) return;
      const known = """ + json.dumps(dict(confirmed) if allowed and confirmed else None) + """, heldUrl = """ + json.dumps(held_url) + """;
      const details = """ + json.dumps(details) + """, here = location.href.split('#')[0];
      if (only && !newPage) {
        if (heldUrl && heldUrl.split('#')[0] === here) return {armed: false, refused: 'held_page'};
        if (checkout()) return {armed: false, refused: 'checkout_page'};
      }
      const key = Symbol.for('nullion.press');
      window[key]?.off();
      const state = window[key] = {held: null, used: false, unsent: false, newPage, settled: false, off: null, settle: null};
      const restore = [];
      let openURL = '';
      try { openURL = new URL(known?.url || '').origin; } catch {}
      const sameTerms = found => !!known && openURL === location.origin && (found.control || '') === (known.control || '')
          && (found.amounts || []).every(text => (known.amounts || []).includes(text));
      const hold = (found, stop) => {
        if (!found || state.used) return false;
        if (sameTerms(found)) { state.used = true; return false; }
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
      const watch = event => {
        // requestSubmit() makes a trusted event. After the script, such an event can be the person's own.
        if (only && event.isTrusted && (event.type !== 'submit' || state.settled)) return;
        if (only && !fromScript(watch, !event.isTrusted)) return;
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
        const at = event.type === 'submit' ? event.submitter || [...target.elements || []].find(el => el.type === 'submit') || target : target;
        // One press sends several events. Once one is held, the rest of the press is held too.
        const found = state.held || (event.type === 'keydown' ? mayCommitByEnter(at) : mayCommit(at)
            || (details && !sendsNothing(at) ? {why: 'filled_details', control: label(composedClosest(at, buttonParts) || at).slice(0, 80), amounts: amountsBy(at)} : null));
        if (!found) harmless = event;
        hold(found, () => { event.preventDefault(); event.stopImmediatePropagation(); });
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
      if (only) {
        // submit() sends without an event, and a request needs no control at all.
        replace(HTMLFormElement.prototype, 'submit', original => function submit() {
          if (!fromScript(submit, true)) return original.call(this);
          const button = [...this.elements].find(el => el.type === 'submit') || this;
          if (!hold(mayCommit(button) || (this.method === 'post' && !searches(this) ? {why: 'sends_a_form', control: ''} : null)))
            return original.call(this);
        });
        const reads = method => ['GET', 'HEAD', 'OPTIONS'].includes(String(method || 'GET').toUpperCase());
        // What the page sends by itself, or after a harmless press of the script, goes on.
        const unsent = skip => fromScript(skip, true) && !(harmless && window.event === harmless) && (state.unsent = true);
        replace(window, 'fetch', original => function send(input, init) {
          if (!reads(init?.method || input?.method) && unsent(send)) return Promise.reject(new Error('Held for confirmation'));
          return original.apply(this, arguments);
        });
        replace(XMLHttpRequest.prototype, 'open', original => function open(method) {
          if (!reads(method) && unsent(open)) throw new Error('Held for confirmation');
          return original.apply(this, arguments);
        });
        replace(navigator, 'sendBeacon', original => function beacon() { return unsent(beacon) ? false : original.apply(this, arguments); });
      }
      // The page's own requests go on once the script is done. Its later clicks stay watched until the next press.
      // Ten seconds later the page is as before, so that a person's own use of it is never held.
      state.settle = () => { state.settled = true; while (restore.length > (only ? 1 : 0)) restore.pop()(); setTimeout(() => state.off(), 10000); };
      state.off = () => {
        for (const name of events) window.removeEventListener(name, watch, {capture: true});
        while (restore.length) restore.pop()();
      };
      // A press can try for several seconds. The verdict normally ends the watch right after it.
      if (newPage) setTimeout(() => state.off(), 60000);
      return {armed: true};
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
      const buttons = [...document.forms].filter(form => new URL(form.action, location.href).pathname === url.pathname)
          .flatMap(form => [...form.elements].filter(el => ['submit', 'image'].includes(el.type)));
      return {held: buttons.some(el => says(el)) ? 'says_so' : null};
    })()"""


def verdict_script(*, keep: bool = False) -> str:
    """What the watch saw. `gone` means that another page replaced it meanwhile."""
    return """(() => {
      const state = window[Symbol.for('nullion.press')];
      if (!state) return {gone: true};
      """ + ("state.settle();" if keep else "state.off();") + """
      // A press inside a frame shows only as focus.
      return {held: state.held, unsent: state.unsent, gone: state.newPage,
              used: state.used || document.activeElement?.tagName === 'IFRAME'};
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
