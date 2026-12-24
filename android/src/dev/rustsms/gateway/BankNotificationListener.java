package dev.rustsms.gateway;

import android.app.Notification;
import android.content.Context;
import android.content.Intent;
import android.content.SharedPreferences;
import android.os.Bundle;
import android.service.notification.NotificationListenerService;
import android.service.notification.StatusBarNotification;
import android.util.Log;

import org.json.JSONArray;
import org.json.JSONObject;

import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * Forwards notifications from allowlisted apps (by default, banking apps)
 * to the Rust core. Everything else is dropped here, before JNI: other
 * apps' notifications never reach Rust, the database or the log.
 *
 * Needs "Notification access" (Settings, or
 * adb shell cmd notification allow_listener dev.rustsms.gateway/.BankNotificationListener).
 */
public class BankNotificationListener extends NotificationListenerService {
    private static final String PREFS = "smsgw";
    private static final String KEY_APPS = "notification_apps";
    private static final String KEY_PENDING = "pending_notifications";
    private static final int MAX_PENDING = 100;

    /** Recently forwarded (key + text hash): apps re-post the same notification on updates. */
    private final Map<String, Boolean> seen = new LinkedHashMap<String, Boolean>(64, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Boolean> e) { return size() > 200; }
    };

    @Override
    public void onListenerConnected() {
        Log.i(GatewayService.TAG, "notification listener connected");
        ensureGatewayRunning(this);
    }

    @Override
    public void onNotificationPosted(StatusBarNotification sbn) {
        Notification n = sbn.getNotification();
        if (n == null || sbn.isOngoing() || (n.flags & Notification.FLAG_GROUP_SUMMARY) != 0) return;
        String pkg = sbn.getPackageName();
        if (!allowedApps(this).contains(pkg)) return;

        Bundle ex = n.extras;
        String title = str(ex.getCharSequence(Notification.EXTRA_TITLE));
        String text = str(ex.getCharSequence(Notification.EXTRA_BIG_TEXT));
        if (text.isEmpty()) text = str(ex.getCharSequence(Notification.EXTRA_TEXT));
        CharSequence[] lines = ex.getCharSequenceArray(Notification.EXTRA_TEXT_LINES);
        if (lines != null && lines.length > 0) {
            StringBuilder sb = new StringBuilder(text);
            for (CharSequence l : lines) {
                if (l == null) continue;
                if (sb.length() > 0) sb.append('\n');
                sb.append(l);
            }
            text = sb.toString();
        }
        if (title.isEmpty() && text.isEmpty()) return;

        String dedupe = sbn.getKey() + '|' + (title + '\n' + text).hashCode();
        synchronized (seen) {
            if (seen.put(dedupe, Boolean.TRUE) != null) return;
        }
        long postedAt = sbn.getPostTime();
        if (!GatewayService.nativeOnNotification(pkg, title, text, postedAt)) {
            // Gateway not started yet (e.g. right after an update): keep it.
            queuePending(this, pkg, title, text, postedAt);
            ensureGatewayRunning(this);
        }
    }

    private static String str(CharSequence cs) { return cs == null ? "" : cs.toString(); }

    private static SharedPreferences prefs(Context ctx) {
        return ctx.createDeviceProtectedStorageContext().getSharedPreferences(PREFS, MODE_PRIVATE);
    }

    /** The allowlist from Rust, cached so it still applies before the gateway starts. */
    private static Set<String> allowedApps(Context ctx) {
        String apps = GatewayService.nativeNotificationApps();
        SharedPreferences p = prefs(ctx);
        if (apps != null) {
            if (!apps.equals(p.getString(KEY_APPS, null))) p.edit().putString(KEY_APPS, apps).apply();
        } else {
            apps = p.getString(KEY_APPS, "");
        }
        return apps.isEmpty() ? new HashSet<>() : new HashSet<>(Arrays.asList(apps.split("\n")));
    }

    private static void ensureGatewayRunning(Context ctx) {
        try {
            ctx.startForegroundService(new Intent(ctx, GatewayService.class));
        } catch (Exception e) {
            // Background start limits: it starts on boot or from the app instead.
            Log.w(GatewayService.TAG, "cannot start gateway from listener: " + e);
        }
    }

    private static synchronized void queuePending(Context ctx, String pkg, String title, String text, long postedAt) {
        SharedPreferences p = prefs(ctx);
        try {
            JSONArray arr = new JSONArray(p.getString(KEY_PENDING, "[]"));
            if (arr.length() >= MAX_PENDING) arr.remove(0);
            arr.put(new JSONObject().put("p", pkg).put("t", title).put("x", text).put("at", postedAt));
            p.edit().putString(KEY_PENDING, arr.toString()).apply();
            Log.i(GatewayService.TAG, "kept notification from " + pkg + " until the gateway starts");
        } catch (Exception e) {
            Log.w(GatewayService.TAG, "cannot keep notification: " + e);
        }
    }

    /** Called by GatewayService once the Rust core is up. */
    static synchronized void flushPending(Context ctx) {
        SharedPreferences p = prefs(ctx);
        String raw = p.getString(KEY_PENDING, null);
        if (raw == null) return;
        try {
            JSONArray arr = new JSONArray(raw);
            for (int i = 0; i < arr.length(); i++) {
                JSONObject o = arr.getJSONObject(i);
                GatewayService.nativeOnNotification(o.getString("p"), o.getString("t"), o.getString("x"), o.getLong("at"));
            }
            Log.i(GatewayService.TAG, "forwarded " + arr.length() + " kept notification(s)");
        } catch (Exception e) {
            Log.w(GatewayService.TAG, "dropping unreadable kept notifications: " + e);
        }
        p.edit().remove(KEY_PENDING).apply();
    }
}
