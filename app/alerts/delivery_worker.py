import asyncio,logging,uuid,json
from .telegram import TelegramClient
from .outbox import Outbox
from ..database.models import AlertDeliveryRow
log=logging.getLogger(__name__)


def record_delivery_success(session_factory,row_id,alert_id,attempt,lease_token,response):
    """Atomically record SENT only when this worker still owns the lease."""
    with session_factory() as session:
        session.add(AlertDeliveryRow(alert_id=alert_id,attempt=attempt,status="SENT",response_json=json.dumps(response)))
        if not Outbox(session).complete(row_id,lease_token):
            session.rollback()
            return False
        # Outbox.complete commits the delivery audit row and SENT transition together.
        return True


def record_delivery_failure(session_factory,row_id,alert_id,attempt,lease_token,error):
    """Atomically record FAILED-attempt metadata only for the current lease owner."""
    with session_factory() as session:
        session.add(AlertDeliveryRow(alert_id=alert_id,attempt=attempt,status="FAILED",error=str(error)[:1000]))
        if not Outbox(session).fail(row_id,lease_token,str(error)):
            session.rollback()
            return False
        # Outbox.fail commits the delivery audit row and retry/dead state together.
        return True


class DeliveryWorker:
    def __init__(self,session_factory,settings): self.Session=session_factory; self.settings=settings; self.worker=str(uuid.uuid4())
    def _renew_lease(self,row_id,lease_token):
        with self.Session() as session:
            return Outbox(session).renew(row_id,lease_token,seconds=60)
    async def run(self):
        if not getattr(self.settings, "enable_telegram_delivery", False):
            log.warning("Telegram delivery disabled by ENABLE_TELEGRAM_DELIVERY=false; outbox remains untouched")
            return
        if not self.settings.telegram_bot_token or not self.settings.telegram_chat_id:
            log.warning('Telegram credentials absent; persistent outbox will remain pending'); return
        client=TelegramClient(self.settings.telegram_bot_token,self.settings.telegram_chat_id)
        try:
            while True:
                row=None
                try:
                    with self.Session() as s:
                        row=Outbox(s).lease(self.worker)
                        if row: row_id=row.id; alert_id=row.alert_id; body=row.body; attempt=row.attempts; lease_token=row.lease_owner
                except Exception:
                    # A transient database outage must not permanently kill the
                    # long-lived delivery task. No lease was returned to this
                    # worker; retry the claim after a short pause.
                    log.exception('Could not claim Telegram outbox row; delivery worker will retry')
                    await asyncio.sleep(5)
                    continue
                if not row:
                    await asyncio.sleep(1); continue
                try:
                    # Keep the database lease alive while Telegram is processing.
                    # This reduces overlapping retries for slow requests; Telegram
                    # and PostgreSQL still cannot provide a shared atomic commit.
                    send_task=asyncio.create_task(client.send(body))
                    while not send_task.done():
                        done,_=await asyncio.wait({send_task},timeout=20)
                        if done:
                            break
                        try:
                            renewed=await asyncio.to_thread(self._renew_lease,row_id,lease_token)
                        except Exception:
                            # A transient renewal-store outage is not evidence that
                            # Telegram failed. Keep awaiting the in-flight send;
                            # recording FAILED here could race a late Telegram
                            # acceptance and cause an avoidable duplicate.
                            log.exception(
                                'Could not renew Telegram lease for alert %s; '
                                'continuing to observe the in-flight send',
                                alert_id,
                            )
                            continue
                        if not renewed:
                            log.warning('Telegram lease renewal lost for alert %s; delivery outcome may need reconciliation',alert_id)
                    response=await send_task
                    try:
                        recorded=record_delivery_success(self.Session,row_id,alert_id,attempt,lease_token,response)
                    except Exception:
                        # Telegram may already have accepted the message. Do not
                        # claim SENT or immediately enqueue another send; leave the
                        # lease to expire so recovery remains conservative.
                        log.exception('Telegram accepted alert %s but delivery audit commit failed; lease expiry will reconcile',alert_id)
                        recorded=False
                    if not recorded:
                        log.warning('Telegram accepted alert %s but SENT was not durably confirmed; lease expiry may cause a duplicate delivery',alert_id)
                except Exception as exc:
                    log.exception('Telegram delivery failed or outcome is uncertain')
                    try:
                        recorded=record_delivery_failure(self.Session,row_id,alert_id,attempt,lease_token,exc)
                    except Exception:
                        # Keep the worker alive through transient audit-store
                        # failures. The uncompleted lease will expire and be
                        # reclaimed; this is at-least-once delivery.
                        log.exception('Could not persist Telegram failure audit for alert %s; lease expiry will recover it',alert_id)
                        recorded=False
                    if not recorded:
                        log.warning('Could not durably record failed attempt for alert %s; lease expiry will recover it',alert_id)
                    delay=getattr(exc,'retry_after',min(2**min(attempt,8),120))
                    await asyncio.sleep(min(max(float(delay),1),300))
        finally: await client.close()
