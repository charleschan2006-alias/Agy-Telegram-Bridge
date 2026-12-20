#!/usr/bin/env python3
"""tinyATB XTEST helper: find & focus a marked terminal window, then drive agy's
BubbleTea v2 AskQuestionModel under a continuous XInput2 physical-key fence.

<mark> is a one-off OSC 2 title written through the asking session's own pts
(`CSI 22;2 t` push, `OSC 2` set, `CSI 23;2 t` pop on drop). Only the session's
terminal window — with the session's tab in front — can display <mark>, so
every step refuses to act unless the target window is active, holds the X
server's real keyboard focus, and STILL shows <mark>.

Subcommands:
  xtest_answer.py find <mark>
      Print the X window id of the ONE terminal window whose title is <mark>,
      waiting up to ~1.5s for the terminal emulator to apply OSC 2.
      Exit: 0 found one; 4 none; 5 more than one.

  xtest_answer.py focus <x_window_id> <mark>
      Activate <x_window_id> via EWMH `_NET_ACTIVE_WINDOW` (source=2, real X
      server timestamp so Mutter switches workspaces when needed) and wait up
      to ~3.0s for `_NET_ACTIVE_WINDOW` AND real X input focus to land while
      <mark> holds.

  xtest_answer.py batch <x_window_id> <mark> <tokens>
      Drive an entire single-question or multi-question AskQuestionModel pass
      under one continuous XInput2 RawKeyPress physical-key fence.
      Comma-separated <tokens>:
        NOP       no pre-Return actions (final Return alone submits option 0)
        D / U     XK_Down / XK_Up
        S         XK_space (KeyToggleCheckbox)
        R / L     XK_Right / XK_Left
        E         XK_Return (intermediate tab advance or enter "Other" write-in)
        P:<hex>   UTF-8 text pasted via X11 PRIMARY selection + Shift+Insert
                  (never touches CLIPBOARD)
      Line protocol on stdin/stdout:
        helper -> `ready` (fence active, window + mark verified)
        caller -> `go` (or `abort`)
        helper -> executes <tokens>, prints `typed`
        caller -> `enter` (or `abort`)
        helper -> presses final XK_Return
      Exit codes:
        0   every action + final Return delivered cleanly
        1   X11 / XInput2 / XTEST unavailable before first key
        2   bad arguments or missing keycode
        3   window gone or no longer a terminal before first key
        4   window not focused before first key
        6   window lost <mark> before first key
        7   partial failure after at least one key/paste was emitted
        10  caller aborted before `go` (nothing typed)
        11  typed, caller withheld final Return
        12  typed, final Return refused (focus or <mark> lost)
        13  physical PC key detected before first synthetic key (nothing typed)
        14  physical PC key detected mid-pass or right after <tokens>
        15  physical PC key detected right before final Return

  xtest_answer.py listen
      Subscribe ONLY to XInput2 `RawKeyPressMask` on the root window (coexisting
      cleanly with `xinput test-xi2 --root` from tinyCTB and receiving zero
      mouse-motion wakeups), print `READY`, and print `KEY` for every physical
      (non-XTEST) key press until killed or X disconnects.

  xtest_answer.py release
      Best-effort KeyRelease for navigation, space, Return, Insert, and Shift_L
      after a timed-out helper had to be killed.
"""

import struct
import sys
import time

TERMINAL_CLASS_HINTS = (
    b"term",
    b"kitty",
    b"alacritty",
    b"konsole",
    b"wezterm",
    b"ghostty",
    b"tilix",
    b"foot",
)


def _is_terminal(win, wc_atom, X):
    prop = win.get_full_property(wc_atom, X.AnyPropertyType)
    val = bytes(prop.value) if prop and prop.value else b""
    low = val.lower()
    return any(hint in low for hint in TERMINAL_CLASS_HINTS)


def _shows_mark(d, win, X, mark):
    want = mark.encode("utf-8")
    for name in ("_NET_WM_NAME", "WM_NAME"):
        prop = win.get_full_property(d.intern_atom(name), X.AnyPropertyType)
        if prop is not None:
            val = prop.value
            raw = val.encode("utf-8") if isinstance(val, str) else bytes(val)
            # Strip trailing NULs some WMs leave on STRING properties
            if raw.rstrip(b"\x00") == want:
                return True
            return False
    return False


def _focus_in(d, target):
    try:
        w = d.get_input_focus().focus
        root_id = d.screen().root.id
        for _ in range(64):
            if isinstance(w, int) or w is None or w.id == root_id:
                return False
            if w.id == target:
                return True
            w = w.query_tree().parent
    except Exception:
        return False
    return False


def _server_time(d, root, X, on_other_event=None):
    try:
        w = root.create_window(
            0,
            0,
            1,
            1,
            0,
            X.CopyFromParent,
            X.InputOutput,
            X.CopyFromParent,
            event_mask=X.PropertyChangeMask,
        )
    except Exception:
        return X.CurrentTime
    try:
        prop = d.intern_atom("_TINYATB_TIME")
        w.change_property(prop, d.intern_atom("STRING"), 8, b"t")
        d.sync()
        stamp = X.CurrentTime
        while d.pending_events():
            ev = d.next_event()
            if (
                ev.type == X.PropertyNotify
                and ev.window.id == w.id
                and ev.atom == prop
                and ev.state == X.PropertyNewValue
            ):
                stamp = max(stamp, ev.time)
            elif on_other_event is not None:
                on_other_event(ev)
        return stamp
    except Exception:
        return X.CurrentTime
    finally:
        try:
            w.destroy()
            d.flush()
        except Exception:
            pass


def do_find(mark):
    from Xlib import X, display

    d = display.Display()
    root = d.screen().root
    cl_atom = d.intern_atom("_NET_CLIENT_LIST")
    wc_atom = d.intern_atom("WM_CLASS")

    def marked():
        prop = root.get_full_property(cl_atom, X.AnyPropertyType)
        found = []
        for wid in (int(w) for w in prop.value) if prop and prop.value else []:
            try:
                win = d.create_resource_object("window", wid)
                if _is_terminal(win, wc_atom, X) and _shows_mark(d, win, X, mark):
                    found.append(wid)
            except Exception:
                continue
        return found

    deadline = time.monotonic() + 1.5
    while True:
        found = marked()
        if len(found) == 1:
            sys.stdout.write(str(found[0]))
            sys.stdout.flush()
            return 0
        if len(found) > 1:
            return 5
        if time.monotonic() >= deadline:
            return 4
        time.sleep(0.03)


def do_focus(target, mark):
    from Xlib import X, display, protocol

    d = display.Display()
    root = d.screen().root
    cl_atom = d.intern_atom("_NET_CLIENT_LIST")
    aw_atom = d.intern_atom("_NET_ACTIVE_WINDOW")
    wc_atom = d.intern_atom("WM_CLASS")

    def clients():
        prop = root.get_full_property(cl_atom, X.AnyPropertyType)
        return [int(w) for w in prop.value] if prop and prop.value else []

    def active():
        prop = root.get_full_property(aw_atom, X.AnyPropertyType)
        aw = int(prop.value[0]) if prop and prop.value else None
        return aw if aw == target and _focus_in(d, target) else None

    if target not in clients():
        return 3
    win = d.create_resource_object("window", target)
    if not _is_terminal(win, wc_atom, X):
        return 3
    if not _shows_mark(d, win, X, mark):
        return 6

    ev = protocol.event.ClientMessage(
        window=win,
        client_type=aw_atom,
        data=(32, [2, _server_time(d, root, X), 0, 0, 0]),
    )
    root.send_event(
        ev, event_mask=X.SubstructureRedirectMask | X.SubstructureNotifyMask
    )
    d.flush()

    deadline = time.monotonic() + 3.0
    while True:
        if not _shows_mark(d, win, X, mark):
            return 6
        if active() == target:
            return 0 if _shows_mark(d, win, X, mark) else 6
        if time.monotonic() >= deadline:
            return 4
        time.sleep(0.05)


def _open_validated(target, mark):
    from Xlib import X, display

    d = display.Display()
    root = d.screen().root
    cl_atom = d.intern_atom("_NET_CLIENT_LIST")
    aw_atom = d.intern_atom("_NET_ACTIVE_WINDOW")
    wc_atom = d.intern_atom("WM_CLASS")
    prop = root.get_full_property(cl_atom, X.AnyPropertyType)
    clients = [int(w) for w in prop.value] if prop and prop.value else []
    if target not in clients:
        return 3
    win = d.create_resource_object("window", target)
    if not _is_terminal(win, wc_atom, X):
        return 3

    def active():
        q = root.get_full_property(aw_atom, X.AnyPropertyType)
        aw = int(q.value[0]) if q and q.value else None
        return aw if aw == target and _focus_in(d, target) else None

    def marked():
        return _shows_mark(d, win, X, mark)

    return d, X, root, active, marked


def _physical_key_watch(d):
    from Xlib.ext import xinput

    try:
        if not d.has_extension("XInputExtension"):
            return None
        xtest_ids = set()
        for dev in d.xinput_query_device(xinput.AllDevices).devices:
            name = dev.name if isinstance(dev.name, bytes) else str(dev.name).encode()
            if b"XTEST" in name:
                xtest_ids.add(dev.deviceid)
        d.screen().root.xinput_select_events(
            [(xinput.AllMasterDevices, xinput.RawKeyPressMask)]
        )
        d.sync()
    except Exception:
        return None

    state = {"hit": False, "xinput": xinput, "xtest_ids": xtest_ids}

    def inspect_event(ev):
        if getattr(ev, "evtype", None) != xinput.RawKeyPress:
            return False
        data = bytes(getattr(ev, "data", b"") or b"")
        if len(data) < 12:
            state["hit"] = True
            return True
        _dev, _time, _detail, source = struct.unpack_from("=HIIH", data, 0)
        if source not in xtest_ids:
            state["hit"] = True
            return True
        return False

    def pressed(extra_handler=None):
        d.sync()
        while d.pending_events():
            ev = d.next_event()
            if not inspect_event(ev) and extra_handler is not None:
                extra_handler(ev)
        return state["hit"]

    pressed.inspect_event = inspect_event
    return pressed


def _serve_selection_request(d, X, protocol, req, payload_bytes):
    targets_atom = d.intern_atom("TARGETS")
    utf8_atom = d.intern_atom("UTF8_STRING")
    text_atom = d.intern_atom("TEXT")
    string_atom = X.STRING
    atom_atom = X.ATOM

    prop = req.property if req.property != X.NONE else req.target
    served_data = False
    try:
        if req.target == targets_atom:
            req.requestor.change_property(
                prop,
                atom_atom,
                32,
                [targets_atom, utf8_atom, string_atom, text_atom],
            )
        elif req.target in (utf8_atom, string_atom, text_atom):
            req.requestor.change_property(prop, req.target, 8, payload_bytes)
            served_data = True
        else:
            prop = X.NONE
    except Exception:
        prop = X.NONE

    notify = protocol.event.SelectionNotify(
        time=req.time,
        requestor=req.requestor,
        selection=req.selection,
        target=req.target,
        property=prop,
    )
    try:
        req.requestor.send_event(notify, event_mask=0)
        d.flush()
    except Exception:
        pass
    return served_data


def _paste_primary_utf8(
    d, X, root, target, active, marked, person, shift_kc, insert_kc, payload_bytes
):
    from Xlib import protocol
    from Xlib.ext import xtest

    primary_atom = X.PRIMARY
    sel_win = root.create_window(
        0, 0, 1, 1, 0, X.CopyFromParent, X.InputOutput, X.CopyFromParent
    )
    shift_down = False
    insert_down = False
    try:
        stamp = _server_time(
            d, root, X, getattr(person, "inspect_event", None)
        )
        sel_win.set_selection_owner(primary_atom, stamp)
        d.sync()
        owner = d.get_selection_owner(primary_atom)
        if owner is None or getattr(owner, "id", None) != sel_win.id:
            return 7
        if active() != target or not marked():
            return 7
        if person():
            return 14

        shift_down = True
        xtest.fake_input(d, X.KeyPress, shift_kc)
        d.sync()
        time.sleep(0.02)
        insert_down = True
        xtest.fake_input(d, X.KeyPress, insert_kc)
        d.sync()
        time.sleep(0.03)
        xtest.fake_input(d, X.KeyRelease, insert_kc)
        insert_down = False
        d.sync()
        time.sleep(0.02)
        xtest.fake_input(d, X.KeyRelease, shift_kc)
        shift_down = False
        d.sync()

        served = {"done": False}

        def on_event(ev):
            if ev.type == X.SelectionRequest and ev.owner.id == sel_win.id:
                if _serve_selection_request(d, X, protocol, ev, payload_bytes):
                    served["done"] = True

        deadline = time.monotonic() + 0.8
        while time.monotonic() < deadline:
            if person(on_event):
                return 14
            if served["done"]:
                break
            time.sleep(0.015)
        if not served["done"]:
            return 7
        time.sleep(0.08)
        if person(on_event):
            return 14
        return 0
    finally:
        if insert_down:
            try:
                xtest.fake_input(d, X.KeyRelease, insert_kc)
            except Exception:
                pass
        if shift_down:
            try:
                xtest.fake_input(d, X.KeyRelease, shift_kc)
            except Exception:
                pass
        try:
            sel_win.destroy()
            d.flush()
        except Exception:
            pass


def _parse_actions(raw):
    from Xlib import XK

    if raw == "NOP":
        return []
    key_map = {
        "D": XK.XK_Down,
        "U": XK.XK_Up,
        "S": XK.XK_space,
        "R": XK.XK_Right,
        "L": XK.XK_Left,
        "E": XK.XK_Return,
    }
    actions = []
    for token in raw.split(","):
        if token in key_map:
            actions.append(("key", key_map[token]))
        elif token.startswith("P:") and len(token) > 2:
            try:
                raw_bytes = bytes.fromhex(token[2:])
                # Strip literal CR/LF so write-in stays single-line until Return
                cleaned = raw_bytes.decode("utf-8").replace("\r", " ").replace("\n", " ").strip()
                if not cleaned:
                    return None
                actions.append(("paste", cleaned.encode("utf-8")))
            except Exception:
                return None
        else:
            return None
    return actions


def do_batch(target, mark, actions):
    from Xlib import XK
    from Xlib.ext import xtest

    opened = _open_validated(target, mark)
    if isinstance(opened, int):
        return opened
    d, X, root, active, marked = opened

    enter_kc = d.keysym_to_keycode(XK.XK_Return)
    shift_kc = d.keysym_to_keycode(XK.XK_Shift_L)
    insert_kc = d.keysym_to_keycode(XK.XK_Insert)
    if enter_kc == 0:
        return 2
    resolved = []
    for kind, val in actions:
        if kind == "key":
            kc = d.keysym_to_keycode(val)
            if kc == 0:
                return 2
            resolved.append(("key", kc))
        else:
            if shift_kc == 0 or insert_kc == 0:
                return 2
            resolved.append(("paste", val))

    person = _physical_key_watch(d)
    if person is None:
        return 1
    if active() != target:
        return 4
    if not marked():
        return 6

    def say(word):
        sys.stdout.write(word + "\n")
        sys.stdout.flush()

    def hear():
        return sys.stdin.readline().strip()

    say("ready")
    if hear() != "go":
        return 10

    started = False
    down = None
    try:
        for kind, val in resolved:
            if active() != target:
                return 7 if started else 4
            if not marked():
                return 7 if started else 6
            if person():
                return 14 if started else 13
            started = True
            if kind == "key":
                down = val
                xtest.fake_input(d, X.KeyPress, val)
                d.sync()
                time.sleep(0.03)
                xtest.fake_input(d, X.KeyRelease, val)
                d.sync()
                down = None
                time.sleep(0.08)
            else:
                rc = _paste_primary_utf8(
                    d,
                    X,
                    root,
                    target,
                    active,
                    marked,
                    person,
                    shift_kc,
                    insert_kc,
                    val,
                )
                if rc != 0:
                    return rc
                time.sleep(0.08)
        if person():
            return 14 if started else 13
        say("typed")
        if hear() != "enter":
            return 11
        if active() != target or not marked():
            return 12
        if person():
            return 15
        down = enter_kc
        xtest.fake_input(d, X.KeyPress, enter_kc)
        d.sync()
        time.sleep(0.04)
        xtest.fake_input(d, X.KeyRelease, enter_kc)
        d.sync()
        down = None
        return 0
    except Exception:
        return 7 if started else 1
    finally:
        if down is not None:
            try:
                xtest.fake_input(d, X.KeyRelease, down)
                d.sync()
            except Exception:
                pass


def do_listen():
    from Xlib import display
    from Xlib.ext import xinput

    d = display.Display()
    if not d.has_extension("XInputExtension"):
        return 1
    xtest_ids = set()
    for dev in d.xinput_query_device(xinput.AllDevices).devices:
        name = dev.name if isinstance(dev.name, bytes) else str(dev.name).encode()
        if b"XTEST" in name:
            xtest_ids.add(dev.deviceid)
    d.screen().root.xinput_select_events(
        [(xinput.AllMasterDevices, xinput.RawKeyPressMask)]
    )
    d.sync()
    sys.stdout.write("READY\n")
    sys.stdout.flush()
    while True:
        ev = d.next_event()
        if getattr(ev, "evtype", None) != xinput.RawKeyPress:
            continue
        data = bytes(getattr(ev, "data", b"") or b"")
        if len(data) >= 12:
            _dev, _time, _detail, source = struct.unpack_from("=HIIH", data, 0)
            if source in xtest_ids:
                continue
        sys.stdout.write("KEY\n")
        sys.stdout.flush()


def do_release():
    from Xlib import X, XK, display
    from Xlib.ext import xtest

    d = display.Display()
    for ks in (
        XK.XK_Return,
        XK.XK_Down,
        XK.XK_Up,
        XK.XK_Left,
        XK.XK_Right,
        XK.XK_space,
        XK.XK_Insert,
        XK.XK_Shift_L,
    ):
        kc = d.keysym_to_keycode(ks)
        if kc:
            xtest.fake_input(d, X.KeyRelease, kc)
    d.sync()
    return 0


def main(argv):
    if len(argv) < 2:
        return 2
    mode = argv[1]
    try:
        if mode == "listen" and len(argv) == 2:
            return do_listen()
        if mode == "release" and len(argv) == 2:
            return do_release()
        if mode == "find" and len(argv) == 3:
            return do_find(argv[2]) if argv[2] else 2
        if len(argv) < 4 or not argv[3]:
            return 2
        target = int(argv[2])
        mark = argv[3]
        if mode == "focus" and len(argv) == 4:
            return do_focus(target, mark)
        if mode == "batch" and len(argv) == 5:
            actions = _parse_actions(argv[4])
            if actions is None:
                return 2
            return do_batch(target, mark, actions)
        return 2
    except Exception:
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
