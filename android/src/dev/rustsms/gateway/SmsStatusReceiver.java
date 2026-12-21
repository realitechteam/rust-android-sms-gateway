package dev.rustsms.gateway;

import android.app.Activity;
import android.content.BroadcastReceiver;
import android.content.Context;
import android.content.Intent;
import android.telephony.SmsManager;

import java.util.concurrent.ConcurrentHashMap;

/** Collects per-part sent/delivered reports and forwards one status per recipient to Rust. */
public class SmsStatusReceiver extends BroadcastReceiver {
    /** key -> {parts not yet sent, parts not yet delivered, failed flag} */
    private static final ConcurrentHashMap<String, int[]> PENDING = new ConcurrentHashMap<>();

    static void expect(String key, int parts) {
        PENDING.put(key, new int[] { parts, parts, 0 });
    }

    @Override
    public void onReceive(Context context, Intent intent) {
        String key = intent.getStringExtra("key");
        if (key == null) return;
        int[] st = PENDING.computeIfAbsent(key, k -> new int[] { 1, 1, 0 });
        String status = null;
        String error = "";
        synchronized (st) {
            if (st[2] == 1) return; // already failed, ignore the rest
            if (GatewayService.ACTION_SENT.equals(intent.getAction())) {
                int code = getResultCode();
                if (code != Activity.RESULT_OK) {
                    st[2] = 1;
                    status = "Failed";
                    error = describe(code);
                } else if (--st[0] == 0) {
                    status = "Sent";
                }
            } else if (GatewayService.ACTION_DELIVERED.equals(intent.getAction())) {
                if (--st[1] == 0) {
                    status = "Delivered";
                    PENDING.remove(key);
                }
            }
        }
        if (status != null) GatewayService.nativeOnSmsStatus(key, status, error);
    }

    private static String describe(int code) {
        switch (code) {
            case SmsManager.RESULT_ERROR_GENERIC_FAILURE: return "generic failure";
            case SmsManager.RESULT_ERROR_RADIO_OFF: return "radio off";
            case SmsManager.RESULT_ERROR_NULL_PDU: return "null PDU";
            case SmsManager.RESULT_ERROR_NO_SERVICE: return "no service (no SIM / no signal)";
            case SmsManager.RESULT_ERROR_LIMIT_EXCEEDED: return "sending limit exceeded";
            case SmsManager.RESULT_ERROR_SHORT_CODE_NOT_ALLOWED: return "short code not allowed";
            default: return "error code " + code;
        }
    }
}
