package whatsmeow_service

import (
	"context"
	"sort"
	"time"
)

const (
	// reconnectSweepInterval e o ritmo do sweep de runtimes zumbi. O backoff por
	// instancia (5min -> 15min -> 30min) e quem limita a frequencia REAL de
	// tentativas; este intervalo so define em quanto tempo um runtime zumbi e
	// notado.
	reconnectSweepInterval = time.Minute

	// reconnectSweepGrace e a folga inicial apos o boot, para nao competir com
	// ConnectOnStartup, que sobe as instancias pareadas no arranque.
	reconnectSweepGrace = 90 * time.Second
)

// StartReconnectSweep roda em background ate ctx.Done() e reconecta instancias
// que ficaram presas com o runtime vivo e o socket morto.
//
// E o fallback para o caso em que os gatilhos normais de ReconnectClient
// desaparecem: ele so e chamado pelo evento Disconnected/KeepAliveTimeout, por
// uma falha de envio ou por uma chamada explicita. Quando a runtime morre sem
// emitir mais eventos (ex.: o cliente novo nem chegou a autenticar), nada mais
// dispara — foi exatamente isso que deixou uma instancia offline por 4 dias em
// 2026-12-14.
func (w *whatsmeowService) StartReconnectSweep(ctx context.Context) {
	select {
	case <-ctx.Done():
		return
	case <-time.After(reconnectSweepGrace):
	}

	ticker := time.NewTicker(reconnectSweepInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.sweepZombieRuntimes()
		}
	}
}

// sweepZombieRuntimes reconecta uma vez cada instancia zumbi elegivel. A chamada
// passa por ReconnectClient (caminho automatico), entao singleflight e backoff
// continuam valendo: com backoff ja armado o sweep nem tenta, o que evita log de
// ruido e mantem o limite de tentativas por instancia.
func (w *whatsmeowService) sweepZombieRuntimes() {
	for _, instanceID := range w.zombieCandidates() {
		w.loggerWrapper.GetLogger(instanceID).LogWarn("[%s] Zombie runtime detected (no socket, session intact) — reconnecting", instanceID)
		if err := w.ReconnectClient(instanceID); err != nil {
			w.loggerWrapper.GetLogger(instanceID).LogError("[%s] Sweep reconnect failed: %v", instanceID, err)
		}
	}
}

// zombieCandidates devolve, em ordem estavel, as instancias que o sweep deve
// reconectar. Filtro, nesta ordem:
//
//   - client ausente do registry: disconnect/logout deliberados removem a
//     entrada (o teardown do StartClient chama DeleteInstance), entao o sweep nao
//     traz de volta uma instancia desligada de proposito;
//   - IsConnected(): ja conectada, ou em pleno handshake de conexao;
//   - sem sessao em memoria (Store.ID): instancia nova/pareando — so QR resolve,
//     e reconectar aqui so geraria QR. IsLoggedIn() nao serve como filtro porque
//     ele zera em todo stream error (ex.: 503) mesmo com a sessao intacta;
//   - backoff automatico ativo: tentativa recente ainda valendo.
//
// Resta a corrida com um disconnect deliberado em andamento (socket caindo agora):
// nesse caso o sweep pode chegar enquanto a entrada ainda esta no registry. A
// janela e a do teardown (milissegundos) e a consequencia e no maximo um
// reconnect indesejado, resolvido com um novo disconnect.
func (w *whatsmeowService) zombieCandidates() []string {
	clients := w.registry.SnapshotClients()
	out := make([]string, 0, len(clients))

	for id, client := range clients {
		if client == nil || client.IsConnected() {
			continue
		}
		if client.Store == nil || client.Store.ID == nil {
			continue
		}
		if remaining := w.registry.ReconnectBackoffRemaining(id); remaining > 0 {
			continue
		}
		out = append(out, id)
	}

	sort.Strings(out)
	return out
}
