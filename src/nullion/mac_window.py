"""What makes the Nullion window a Mac window: one header, real menus, the count in the Dock.

pywebview opens the window and shows the page. Everything here goes straight to macOS through the same PyObjC that
pywebview brings along. All of it must run on the main thread, ``on_main_thread`` brings a call there.
"""
from __future__ import annotations

from collections.abc import Callable

import AppKit
import Foundation
import objc
from PyObjCTools import AppHelper

from nullion.window_state import WindowState

on_main_thread = AppHelper.callAfter
_ZOOM_STEP = 0.1
_COMMAND, _SHIFT, _OPTION, _CONTROL = (AppKit.NSEventModifierFlagCommand, AppKit.NSEventModifierFlagShift,
                                       AppKit.NSEventModifierFlagOption, AppKit.NSEventModifierFlagControl)

# A page of Nullion has no use for these. Copying, pasting, looking up and spelling stay.
_BROWSER_MENU_ITEMS = {
    "WKMenuItemIdentifierGoBack", "WKMenuItemIdentifierGoForward", "WKMenuItemIdentifierReload",
    "WKMenuItemIdentifierOpenLink", "WKMenuItemIdentifierOpenLinkInNewWindow",
    "WKMenuItemIdentifierOpenImageInNewWindow", "WKMenuItemIdentifierOpenFrameInNewWindow",
    "WKMenuItemIdentifierOpenMediaInNewWindow", "WKMenuItemIdentifierDownloadLinkedFile",
    "WKMenuItemIdentifierInspectElement",
}

# Title, what happens, key, and modifiers if they are not only Command. A name with a colon is an action of macOS,
# everything else is a command for the page (WINDOW_COMMANDS in web_app.py) or for this window.
_LINE = None
_MENUS = (
    ("Nullion", (
        ("About Nullion", "about", ""), _LINE,
        ("Settings…", "settings", ","), _LINE,
        ("Services", "services", ""), _LINE,
        ("Hide Nullion", "hide:", "h"),
        ("Hide Others", "hideOtherApplications:", "h", _COMMAND | _OPTION),
        ("Show All", "unhideAllApplications:", ""), _LINE,
        ("Quit Nullion", "terminate:", "q"),
    )),
    ("File", (("New Chat", "new-chat", "n"), ("Open Files Folder", "files", "o"), _LINE,
              ("Close Window", "performClose:", "w"))),
    ("Edit", (
        ("Undo", "undo:", "z"), ("Redo", "redo:", "z", _COMMAND | _SHIFT), _LINE,
        ("Cut", "cut:", "x"), ("Copy", "copy:", "c"), ("Paste", "paste:", "v"),
        ("Paste and Match Style", "pasteAsPlainText:", "v", _COMMAND | _SHIFT | _OPTION),
        ("Select All", "selectAll:", "a"),
    )),
    ("View", (
        ("Chat", "chat", "1"), ("History", "history", "2"), ("Needs You", "attention", "3"), ("Tasks", "tasks", "4"),
        ("Scheduled", "scheduled", "5"), ("Trackers", "trackers", "6"), ("Memory", "memory", "7"),
        ("Skills", "skills", "8"), ("Permissions", "control", "9"), _LINE,
        ("Actual Size", "zoom-reset", "0"), ("Zoom In", "zoom-in", "+"), ("Zoom Out", "zoom-out", "-"), _LINE,
        ("Enter Full Screen", "toggleFullScreen:", "f", _COMMAND | _CONTROL),
    )),
    ("Window", (("Minimize", "performMiniaturize:", "m"), ("Zoom", "performZoom:", ""), _LINE,
                ("Bring All to Front", "arrangeInFront:", ""))),
)


def _color(value: str):
    red, green, blue = (int(value[at:at + 2], 16) / 255 for at in (1, 3, 5))
    return AppKit.NSColor.colorWithSRGBRed_green_blue_alpha_(red, green, blue, 1.0)


def is_dark() -> bool:
    return Foundation.NSUserDefaults.standardUserDefaults().stringForKey_("AppleInterfaceStyle") == "Dark"


class _NullionWindowHelper(AppKit.NSObject):
    """macOS calls Objective-C objects only, so this one passes everything on to MacWindow."""

    def menuCommand_(self, item):
        self.owner.command(str(item.representedObject()))

    def userContentController_didReceiveScriptMessage_(self, _controller, message):
        self.owner.header_pressed(message.body())

    def windowEntersFullScreen_(self, _notification):
        self.owner.full_screen(True)

    def windowLeavesFullScreen_(self, _notification):
        self.owner.full_screen(False)

    def windowHasLeftFullScreen_(self, _notification):
        self.owner.show_bar()  # macOS ignores this until the window is back.

class MacWindow:
    def __init__(self, window, state: WindowState, *, version: str, colors: Callable[[bool], str]) -> None:
        self._window = window
        self._state = state
        self._version = version
        self._colors = colors
        self._web = None
        self._helper = _NullionWindowHelper.alloc().init()
        self._helper.owner = self
        # Scroll bars show while scrolling. This only counts for someone who never chose anything in System Settings.
        Foundation.NSUserDefaults.standardUserDefaults().registerDefaults_({"AppleShowScrollBars": "WhenScrolling"})

    # ── Opening ──

    def before_show(self) -> None:
        """pywebview has made the window and not shown it yet."""
        from webview.platforms.cocoa import BrowserView

        native = self._window.native
        self._web = BrowserView.instances[self._window.uid].webview
        # The page also fills the title bar. An empty tool bar makes that as high as the header of the page.
        native.setStyleMask_(native.styleMask() | AppKit.NSWindowStyleMaskFullSizeContentView)
        native.setTitlebarAppearsTransparent_(True)
        native.setTitleVisibility_(AppKit.NSWindowTitleHidden)
        native.setToolbar_(AppKit.NSToolbar.alloc().initWithIdentifier_("nullion"))
        native.setToolbarStyle_(AppKit.NSWindowToolbarStyleUnified)
        native.setTitlebarSeparatorStyle_(AppKit.NSTitlebarSeparatorStyleNone)
        native.setTabbingMode_(AppKit.NSWindowTabbingModeDisallowed)
        native.contentView().superview().subviews().lastObject().setBackgroundColor_(AppKit.NSColor.clearColor())
        self._web.setValue_forKey_(False, "drawsBackground")  # Until the page is drawn, the color of the window shows.
        self._web.setPageZoom_(self._state.zoom)
        self._web.configuration().userContentController().addScriptMessageHandler_name_(self._helper, "nullionHeader")
        self.set_theme(self._state.theme)
        if self._state.mac_frame:
            native.setFrameFromString_(self._state.mac_frame)
        center = Foundation.NSNotificationCenter.defaultCenter()
        for name, selector, sender in (
            (AppKit.NSWindowDidEnterFullScreenNotification, b"windowEntersFullScreen:", native),
            (AppKit.NSWindowWillExitFullScreenNotification, b"windowLeavesFullScreen:", native),
            (AppKit.NSWindowDidExitFullScreenNotification, b"windowHasLeftFullScreen:", native),
        ):
            center.addObserver_selector_name_object_(self._helper, selector, name, sender)
        _shorten_context_menu(BrowserView.WebKitHost)

    def set_menus(self) -> None:
        """Must run after pywebview has set its own menus."""
        bar = AppKit.NSMenu.alloc().init()
        for title, items in _MENUS:
            menu = AppKit.NSMenu.alloc().initWithTitle_(title)
            for item in items:
                menu.addItem_(AppKit.NSMenuItem.separatorItem() if item is _LINE else self._menu_item(*item))
            place = bar.addItemWithTitle_action_keyEquivalent_(title, None, "")
            place.setSubmenu_(menu)
            if title == "Window":
                AppKit.NSApp.setWindowsMenu_(menu)
        AppKit.NSApp.setMainMenu_(bar)

    def _menu_item(self, title: str, action: str, key: str, modifiers: int = _COMMAND):
        own = not action.endswith(":")
        item = AppKit.NSMenuItem.alloc().initWithTitle_action_keyEquivalent_(
            title, None if action == "services" else "menuCommand:" if own else action, key)
        item.setKeyEquivalentModifierMask_(modifiers)
        if action == "services":
            services = AppKit.NSMenu.alloc().initWithTitle_(title)
            item.setSubmenu_(services)
            AppKit.NSApp.setServicesMenu_(services)
        elif own:
            item.setTarget_(self._helper)
            item.setRepresentedObject_(action)
        return item

    # ── What the person does ──

    def command(self, name: str) -> None:
        if name == "about":
            AppKit.NSApp.orderFrontStandardAboutPanelWithOptions_({
                "ApplicationName": "Nullion", "ApplicationVersion": self._version, "Version": ""})
        elif name.startswith("zoom-"):
            now = self._state.zoom
            zoom = {"zoom-in": now + _ZOOM_STEP, "zoom-out": now - _ZOOM_STEP}.get(name, 1.0)
            self._state.keep(zoom=round(min(1.6, max(0.9, zoom)), 1))
            self._web.setPageZoom_(self._state.zoom)
        else:
            self._run(f"window.windowCommand && windowCommand('{name}')")

    def _run(self, script: str) -> None:
        self._web.evaluateJavaScript_completionHandler_(script, None)

    def header_pressed(self, clicks: object) -> None:
        """The page reports a press on an empty part of its header, which is the title bar of this window."""
        native, event = self._window.native, AppKit.NSApp.currentEvent()
        if clicks == 2:
            wish = Foundation.NSUserDefaults.standardUserDefaults().stringForKey_("AppleActionOnDoubleClick")
            if wish == "Minimize":
                native.performMiniaturize_(None)
            elif wish != "None":
                native.performZoom_(None)
        elif event is not None and AppKit.NSEvent.pressedMouseButtons() & 1:
            native.performWindowDragWithEvent_(event)

    def full_screen(self, on: bool) -> None:
        # The bar would lie on the page there, and the buttons need no room.
        if on:
            self._window.native.toolbar().setVisible_(False)
        self._run(f"document.documentElement.toggleAttribute('data-full-screen', {'true' if on else 'false'})")

    def show_bar(self) -> None:
        self._window.native.toolbar().setVisible_(True)

    def keep_place(self) -> None:
        native = self._window.native
        if not native.styleMask() & AppKit.NSWindowStyleMaskFullScreen and not native.isMiniaturized():
            self._state.keep(mac_frame=str(native.stringWithSavedFrame()))

    # ── What the page tells ──

    def set_theme(self, theme: str) -> None:
        native = self._window.native
        name = {"light": AppKit.NSAppearanceNameAqua, "dark": AppKit.NSAppearanceNameDarkAqua}.get(theme)
        native.setAppearance_(AppKit.NSAppearance.appearanceNamed_(name) if name else None)
        native.setBackgroundColor_(_color(self._colors(theme == "dark" if theme else is_dark())))

    def set_count(self, count: int) -> None:
        AppKit.NSApp.dockTile().setBadgeLabel_(str(count) if count else None)

    def ask_for_attention(self) -> None:
        """The Dock icon jumps once. A test notification didn't show, probably because Apple's signature is missing."""
        AppKit.NSApp.requestUserAttention_(AppKit.NSInformationalRequest)  # Does nothing while Nullion is in front.


def _shorten_context_menu(web_view_class) -> None:
    """pywebview takes away the whole menu, and with it copying, pasting and spelling."""
    def willOpenMenu_withEvent_(self, menu, _event):
        for item in list(menu.itemArray()):
            if str(item.identifier() or "") in _BROWSER_MENU_ITEMS:
                menu.removeItem_(item)
        while menu.numberOfItems() and menu.itemAtIndex_(0).isSeparatorItem():
            menu.removeItemAtIndex_(0)

    objc.classAddMethods(web_view_class, [willOpenMenu_withEvent_])
