package gateway

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
)

// queueTicketHeader carries the name a caller gives its model request to ask for its place in the key's queue.
const queueTicketHeader = "X-Queue-Ticket"

type queuePlace struct {
	Position int `json:"position"`
	// EstimatedSeconds until its turn; left out while there is nothing to estimate it from.
	EstimatedSeconds int `json:"estimated_seconds,omitempty"`
}

// QueuePosition answers where the caller's own request with this ticket waits. It is asked about once a second
// while a person waits, so unlike other calls it leaves no request record.
func (g *Gateway) QueuePosition(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	w.Header().Set("Cache-Control", "no-store")
	k, e := g.findKey(ctx, token(r))
	if e != nil {
		status, code, message := authFailure(e)
		writeError(w, status, code, message)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	place := g.keyQueue.Place(k.ID, chi.URLParam(r, "ticket"))
	_ = json.NewEncoder(w).Encode(queuePlace{Position: place.Position, EstimatedSeconds: int(math.Ceil(place.Wait.Seconds()))})
}
