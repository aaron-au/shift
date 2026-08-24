package api

import (
	"errors"
	"net/http"

	"github.com/aaron-au/shift/hub/internal/perm"
	"github.com/aaron-au/shift/hub/internal/store"
)

// User administration (ADR-0054 §2).
//
// Before this file the hub had no route for it at all: `store.SetUserRole`
// existed and nothing called it, so the only path from admin to viewer was
// hand-written SQL. That is why "everyone is an admin" was not merely the
// default — it was the only reachable state.
//
// Two listings, and the distinction is the whole model: GRANTS are who MAY log
// in and at what role, USERS are who has. Editing a grant changes access;
// editing a user would not, because the grant is re-applied at the next login.

// listGrants returns the account's membership list.
func (a *api) listGrants(w http.ResponseWriter, r *http.Request) {
	gs, err := a.st.Grants(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if gs == nil {
		gs = []store.Grant{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"grants": gs})
}

// putGrant creates or updates one grant.
func (a *api) putGrant(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Issuer string `json:"issuer"`
		Kind   string `json:"match_kind"`
		Value  string `json:"match_value"`
		Role   string `json:"role"`
	}
	if err := readBody(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	// An unset issuer means the hub's own configured one, which is what an
	// administrator means every time but the rare multi-IdP case. Guessing
	// wrong here would create a grant that silently never matches.
	if req.Issuer == "" && a.opts.OIDC != nil {
		req.Issuer = a.opts.OIDC.Issuer()
	}
	if req.Issuer == "" {
		writeErr(w, http.StatusUnprocessableEntity,
			errors.New("issuer is required (this hub has no OIDC issuer configured to default to)"))
		return
	}
	if !perm.Valid(req.Role) {
		writeErr(w, http.StatusUnprocessableEntity,
			errors.New("role must be one of: admin, publisher, developer, operator, viewer"))
		return
	}
	g, err := a.st.PutGrant(r.Context(), req.Issuer, req.Kind, req.Value, req.Role, actor(r))
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	// Audited as a privilege change, because it is one. The match VALUE is an
	// identity, not payload or a secret, and an audit trail that omits who was
	// granted what answers nothing.
	_ = a.st.Audit(r.Context(), actor(r), "grant.put", req.Kind+":"+req.Value,
		map[string]any{"role": req.Role, "issuer": req.Issuer})
	writeJSON(w, http.StatusOK, g)
}

// deleteGrant revokes a grant.
//
// It does NOT delete the user row the grant admitted: the row is the record of
// who has logged in, and the login path consults the grant, so the identity is
// refused at its next request either way.
func (a *api) deleteGrant(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := a.st.DeleteGrant(r.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeErr(w, http.StatusNotFound, errors.New("no such grant"))
			return
		}
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_ = a.st.Audit(r.Context(), actor(r), "grant.delete", id, nil)
	w.WriteHeader(http.StatusNoContent)
}

// listUsers returns the identities that have actually logged in.
func (a *api) listUsers(w http.ResponseWriter, r *http.Request) {
	us, err := a.st.Users(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if us == nil {
		us = []store.User{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"users": us})
}
