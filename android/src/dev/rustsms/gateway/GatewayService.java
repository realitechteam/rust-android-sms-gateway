package dev.rustsms.gateway;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.app.Service;
import android.content.Context;
import android.content.Intent;
import android.content.SharedPreferences;
import android.os.Build;
import android.os.IBinder;
import android.os.PowerManager;
import android.telephony.SmsManager;
import android.telephony.TelephonyManager;
import android.util.Log;

import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Foreground service hosting the Rust core (libsmsgw.so).
 * Rust runs the HTTP API and queue; this class only talks to SmsManager.
 */
public class GatewayService extends Service {
    static { System.loadLibrary("smsgw"); }

    static final String TAG = "smsgw";
    static final int PORT = 8080;
    static final String ACTION_SENT = "dev.rustsms.gateway.SENT";
    static final String ACTION_DELIVERED = "dev.rustsms.gateway.DELIVERED";
    private static final String CHANNEL = "gateway";
    private static final AtomicInteger REQUEST_CODE = new AtomicInteger(1);

    private final ExecutorService sendExecutor = Executors.newSingleThreadExecutor();
    private PowerManager.WakeLock wakeLock;

    // ---- implemented in Rust (rust/src/lib.rs)
    private native String nativeStart(int port, String user, String pass, String dbPath);
    static native void nativeStop();
    static native void nativeOnSmsStatus(String key, String state, String error);
    static native void nativeOnSmsReceived(String from, String body, long timestampMs);
    static native String nativeNotificationApps();
    static native boolean nativeOnNotification(String pkg, String title, String text, long postedAtMs);

    static String[] credentials(Context ctx) {
        // Device-protected storage: readable before the first unlock after a reboot.
        SharedPreferences p = ctx.createDeviceProtectedStorageContext().getSharedPreferences("smsgw", MODE_PRIVATE);
        String pass = p.getString("pass", null);
        if (pass == null) {
            String alphabet = "abcdefghjkmnpqrstuvwxyzABCDEFGHJKLMNPQRSTUVWXYZ23456789";
            SecureRandom rnd = new SecureRandom();
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < 16; i++) sb.append(alphabet.charAt(rnd.nextInt(alphabet.length())));
            pass = sb.toString();
            p.edit().putString("user", "sms").putString("pass", pass).apply();
        }
        return new String[] { p.getString("user", "sms"), pass };
    }

    @Override
    public void onCreate() {
        super.onCreate();
        NotificationManager nm = getSystemService(NotificationManager.class);
        nm.createNotificationChannel(new NotificationChannel(CHANNEL, "SMS Gateway", NotificationManager.IMPORTANCE_LOW));
        startForeground(1, buildNotification("Starting…"));

        // A dedicated gateway phone should keep serving with the screen off.
        PowerManager pm = getSystemService(PowerManager.class);
        wakeLock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "smsgw:server");
        wakeLock.acquire();
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        String[] cred = credentials(this);
        // Device-protected storage, like the credentials: the gateway starts on
        // LOCKED_BOOT_COMPLETED, before credential-encrypted storage exists.
        String db = createDeviceProtectedStorageContext().getDatabasePath("smsgw.db").getAbsolutePath();
        String err = nativeStart(PORT, cred[0], cred[1], db);
        if (err == null) BankNotificationListener.flushPending(this);
        String text = err == null ? "API on port " + PORT + " (user: " + cred[0] + ")" : "Error: " + err;
        Log.i(TAG, text);
        getSystemService(NotificationManager.class).notify(1, buildNotification(text));
        return START_STICKY;
    }

    @Override
    public void onDestroy() {
        nativeStop();
        sendExecutor.shutdown();
        if (wakeLock != null && wakeLock.isHeld()) wakeLock.release();
        super.onDestroy();
    }

    @Override
    public IBinder onBind(Intent intent) { return null; }

    private Notification buildNotification(String text) {
        PendingIntent open = PendingIntent.getActivity(this, 0,
                new Intent(this, MainActivity.class), PendingIntent.FLAG_IMMUTABLE);
        return new Notification.Builder(this, CHANNEL)
                .setSmallIcon(android.R.drawable.sym_action_chat)
                .setContentTitle("Rust SMS Gateway")
                .setContentText(text)
                .setContentIntent(open)
                .setOngoing(true)
                .build();
    }

    /** Called from the Rust sender thread. Must return quickly. */
    @SuppressWarnings("unused")
    void sendSms(final String key, final String phone, final String text) {
        sendExecutor.execute(() -> doSend(key, phone, text));
    }

    private void doSend(String key, String phone, String text) {
        try {
            // Without a ready SIM, SmsManager silently holds the message and never reports back.
            int sim = getSystemService(TelephonyManager.class).getSimState();
            if (sim != TelephonyManager.SIM_STATE_READY) {
                nativeOnSmsStatus(key, "Failed", sim == TelephonyManager.SIM_STATE_ABSENT
                        ? "no SIM card" : "SIM not ready (state " + sim + ")");
                return;
            }
            SmsManager sm = Build.VERSION.SDK_INT >= 31
                    ? getSystemService(SmsManager.class)
                    : SmsManager.getDefault();
            ArrayList<String> parts = sm.divideMessage(text);
            int n = parts.size();
            SmsStatusReceiver.expect(key, n);
            ArrayList<PendingIntent> sent = new ArrayList<>();
            ArrayList<PendingIntent> delivered = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                sent.add(statusIntent(ACTION_SENT, key));
                delivered.add(statusIntent(ACTION_DELIVERED, key));
            }
            if (n == 1) {
                sm.sendTextMessage(phone, null, text, sent.get(0), delivered.get(0));
            } else {
                sm.sendMultipartTextMessage(phone, null, parts, sent, delivered);
            }
            Log.i(TAG, "handed " + key + " to SmsManager (" + n + " part(s))");
        } catch (Exception e) {
            Log.w(TAG, "send " + key + " failed", e);
            nativeOnSmsStatus(key, "Failed", e.toString());
        }
    }

    private PendingIntent statusIntent(String action, String key) {
        Intent i = new Intent(action).setClass(this, SmsStatusReceiver.class).putExtra("key", key);
        return PendingIntent.getBroadcast(this, REQUEST_CODE.incrementAndGet(), i,
                PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_ONE_SHOT);
    }
}
