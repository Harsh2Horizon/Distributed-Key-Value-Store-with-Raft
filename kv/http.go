package kv

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"

	"raftkv/raft"
)

// HTTPHandler exposes the KVServer over a small REST API:
//
//	GET    /kv/{key}            -> 200 + value, or 404 if absent
//	PUT    /kv/{key}            -> 204; body is the value
//	PUT    /kv/{key}?cas=OLD    -> 204 if current==OLD swapped, else 409
//	DELETE /kv/{key}            -> 204
//	GET    /status             -> JSON node status
//
// Writes accept optional X-Client-Id and X-Seq headers; supplying a stable
// client id and a strictly increasing sequence number gives exactly-once
// semantics across retries. Requests to a follower are answered with a 307
// redirect to the current leader (when known), so a client can follow redirects
// to reach the leader.
type HTTPHandler struct {
	kv       *KVServer
	peerHTTP map[raft.NodeID]string // leader NodeID -> client-facing base URL
	mux      *http.ServeMux
}

// NewHTTPHandler builds the REST handler. peerHTTP maps each node's ID to its
// client base URL (e.g. "http://10.0.0.2:8080") for leader redirection.
func NewHTTPHandler(kv *KVServer, peerHTTP map[raft.NodeID]string) *HTTPHandler {
	h := &HTTPHandler{kv: kv, peerHTTP: peerHTTP, mux: http.NewServeMux()}
	h.mux.HandleFunc("GET /kv/{key}", h.handleGet)
	h.mux.HandleFunc("PUT /kv/{key}", h.handlePut)
	h.mux.HandleFunc("DELETE /kv/{key}", h.handleDelete)
	h.mux.HandleFunc("GET /status", h.handleStatus)
	return h
}

func (h *HTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) { h.mux.ServeHTTP(w, r) }

func (h *HTTPHandler) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	value, found, err := h.kv.Get(key)
	if err != nil {
		h.writeErr(w, r, err)
		return
	}
	if !found {
		http.Error(w, "key not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = io.WriteString(w, value)
}

func (h *HTTPHandler) handlePut(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, "reading body", http.StatusBadRequest)
		return
	}
	clientID, seq := clientStamp(r)

	if compare := r.URL.Query().Get("cas"); r.URL.Query().Has("cas") {
		swapped, err := h.kv.CAS(key, compare, string(body), clientID, seq)
		if err != nil {
			h.writeErr(w, r, err)
			return
		}
		if !swapped {
			http.Error(w, "compare failed", http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}

	if err := h.kv.Put(key, string(body), clientID, seq); err != nil {
		h.writeErr(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *HTTPHandler) handleDelete(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	clientID, seq := clientStamp(r)
	if err := h.kv.Delete(key, clientID, seq); err != nil {
		h.writeErr(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *HTTPHandler) handleStatus(w http.ResponseWriter, r *http.Request) {
	term, isLeader := h.kv.rf.GetState()
	resp := map[string]any{
		"id":       h.kv.rf.ID(),
		"term":     term,
		"isLeader": isLeader,
		"leader":   h.kv.rf.LeaderID(),
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

// writeErr maps service errors to HTTP responses, redirecting to the leader when
// this node is not it.
func (h *HTTPHandler) writeErr(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, ErrNotLeader):
		if base, ok := h.peerHTTP[h.kv.LeaderHint()]; ok && base != "" {
			http.Redirect(w, r, base+r.URL.RequestURI(), http.StatusTemporaryRedirect)
			return
		}
		http.Error(w, "no leader available; retry", http.StatusServiceUnavailable)
	case errors.Is(err, ErrTimeout):
		http.Error(w, "timed out; retry", http.StatusServiceUnavailable)
	default:
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func clientStamp(r *http.Request) (string, uint64) {
	clientID := r.Header.Get("X-Client-Id")
	seq, _ := strconv.ParseUint(r.Header.Get("X-Seq"), 10, 64)
	return clientID, seq
}
