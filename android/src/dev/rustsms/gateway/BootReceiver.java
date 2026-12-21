package dev.rustsms.gateway;

import android.content.BroadcastReceiver;
import android.content.Context;
import android.content.Intent;

public class BootReceiver extends BroadcastReceiver {
    @Override
    public void onReceive(Context context, Intent intent) {
        String a = intent.getAction();
        if (Intent.ACTION_LOCKED_BOOT_COMPLETED.equals(a) || Intent.ACTION_BOOT_COMPLETED.equals(a)) {
            context.startForegroundService(new Intent(context, GatewayService.class));
        }
    }
}
