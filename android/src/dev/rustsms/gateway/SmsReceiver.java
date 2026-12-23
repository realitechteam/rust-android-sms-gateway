package dev.rustsms.gateway;

import android.content.BroadcastReceiver;
import android.content.Context;
import android.content.Intent;
import android.provider.Telephony;
import android.telephony.SmsMessage;

import java.util.LinkedHashMap;
import java.util.Map;

/** Incoming SMS -> Rust inbox + webhooks. Joins multipart messages per sender. */
public class SmsReceiver extends BroadcastReceiver {
    @Override
    public void onReceive(Context context, Intent intent) {
        if (!Telephony.Sms.Intents.SMS_RECEIVED_ACTION.equals(intent.getAction())) return;
        SmsMessage[] msgs = Telephony.Sms.Intents.getMessagesFromIntent(intent);
        if (msgs == null || msgs.length == 0) return;
        Map<String, StringBuilder> bodies = new LinkedHashMap<>();
        // Device clock: the SMSC timestamp in the PDU is often wrong (observed ~14h off on a VN MVNO).
        long ts = System.currentTimeMillis();
        for (SmsMessage m : msgs) {
            String from = m.getDisplayOriginatingAddress();
            bodies.computeIfAbsent(from, k -> new StringBuilder()).append(m.getMessageBody());
        }
        for (Map.Entry<String, StringBuilder> e : bodies.entrySet()) {
            GatewayService.nativeOnSmsReceived(e.getKey(), e.getValue().toString(), ts);
        }
    }
}
