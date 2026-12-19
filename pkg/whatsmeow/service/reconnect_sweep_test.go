package whatsmeow_service

import (
	"testing"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

// novoClient monta um *whatsmeow.Client sem rede: NewClient so envolve o
// device store, e o socket nasce nil — ou seja, IsConnected() = false, que e
// exatamente o estado de um runtime zumbi.
func novoClient(comSessao bool) *whatsmeow.Client {
	device := &store.Device{}
	if comSessao {
		jid := types.JID{User: "554188855881", Server: types.DefaultUserServer}
		device.ID = &jid
	}
	return whatsmeow.NewClient(device, nil)
}

// TestReconnectBackoffGateCobreApenasCamadaAutomatica garante que o backoff
// protege so o caminho automatico: uma chamada deliberada (POST
// /instance/reconnect, cron de recuperacao) nunca pode morrer em
// `500 reconnect backoff active` — foi o que queimou a unica tentativa de
// recuperacao de 24h do consumidor em 2026-12-14 e deixou a instancia offline
// por 4 dias.
func TestReconnectBackoffGateCobreApenasCamadaAutomatica(t *testing.T) {
	w := &whatsmeowService{registry: NewClientRegistry()}

	// Sem falha registrada: automatica livre.
	if _, blocked := w.reconnectBackoffGate("a", false); blocked {
		t.Fatal("sem backoff, reconexao automatica nao pode ser bloqueada")
	}

	w.registry.RegisterReconnectFailure("a")

	if _, blocked := w.reconnectBackoffGate("a", false); !blocked {
		t.Fatal("com backoff ativo, reconexao automatica deveria ser bloqueada")
	}
	if _, blocked := w.reconnectBackoffGate("a", true); blocked {
		t.Fatal("chamada explicita nao pode ser bloqueada pelo backoff de retries automaticos")
	}

	// O backoff e por instancia: outra nao e afetada.
	if _, blocked := w.reconnectBackoffGate("b", false); blocked {
		t.Fatal("backoff vazou para outra instancia")
	}

	// Connected zera o backoff e libera o caminho automatico de novo.
	w.registry.ClearReconnectBackoff("a")
	if _, blocked := w.reconnectBackoffGate("a", false); blocked {
		t.Fatal("apos ClearReconnectBackoff, reconexao automatica deveria estar livre")
	}
}

// TestZombieCandidatesCobreOsFiltrosDoSweep exercita a selecao do sweep: so
// entra quem tem client registrado, socket morto, sessao em memoria e nenhum
// backoff automatico ativo.
func TestZombieCandidatesCobreOsFiltrosDoSweep(t *testing.T) {
	registry := NewClientRegistry()
	w := &whatsmeowService{registry: registry}

	// Runtime zumbi classico: sessao existente, socket morto.
	registry.SetClient("zumbi", novoClient(true))
	// Instancia nova/pareando: sem sessao so QR resolve — reconectar so geraria QR.
	registry.SetClient("pareando", novoClient(false))
	// Tentativa recente: o backoff ainda vale, o sweep nao pode insistir.
	registry.SetClient("backoff", novoClient(true))
	registry.RegisterReconnectFailure("backoff")
	// Entrada sem client (teardown de um disconnect/logout deliberado).
	registry.SetClient("sem-client", nil)

	got := w.zombieCandidates()
	if len(got) != 1 || got[0] != "zumbi" {
		t.Fatalf("zombieCandidates = %v, quer apenas [zumbi]", got)
	}
}

// TestZombieCandidatesVazioQuandoNadaElegivel garante que o sweep nao roda a
// toa quando nao ha runtime zumbi.
func TestZombieCandidatesVazioQuandoNadaElegivel(t *testing.T) {
	registry := NewClientRegistry()
	w := &whatsmeowService{registry: registry}

	if got := w.zombieCandidates(); len(got) != 0 {
		t.Fatalf("registry vazio devolveu %v, quer []", got)
	}

	registry.SetClient("pareando", novoClient(false))
	registry.RegisterReconnectFailure("pareando")

	if got := w.zombieCandidates(); len(got) != 0 {
		t.Fatalf("zombieCandidates = %v, quer []", got)
	}
}
