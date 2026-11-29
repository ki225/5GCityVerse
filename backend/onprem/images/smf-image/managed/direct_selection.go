package sbi

import (
	"net/http"

	smfcontext "github.com/free5gc/smf/internal/context"
	"github.com/gin-gonic/gin"
)

// A target selects the UPF for an upcoming PDU. An empty target reads the serving UPF.
func (s *Server) directSessionSelection(c *gin.Context) {
	var request struct {
		SUPI      string `json:"supi"`
		SessionID int32  `json:"pduSessionId"`
		Target    string `json:"target"`
	}
	if err := c.ShouldBindJSON(&request); err != nil || request.SUPI == "" || request.SessionID < 1 || request.SessionID > 15 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "supi and PDU session ID (1..15) required"})
		return
	}
	if request.Target == "" {
		sm := smfcontext.GetSMContextById(request.SUPI, request.SessionID)
		if sm != nil {
			sm.SMLock.Lock()
			defer sm.SMLock.Unlock()
			if node := sm.SelectedUPF; node != nil && node.UPF != nil {
				c.JSON(http.StatusOK, gin.H{"name": node.Name, "upfId": node.UPF.UUID()})
				return
			}
		}
		c.JSON(http.StatusNotFound, gin.H{"error": "no serving UPF for this PDU"})
		return
	}
	upi := smfcontext.GetUserPlaneInformation()
	upi.Mu.RLock()
	defer upi.Mu.RUnlock()
	for _, node := range upi.UPFs {
		if node.UPF != nil && (request.Target == node.Name || request.Target == node.UPF.UUID()) {
			smfcontext.SetNextSessionTarget(request.SUPI, request.SessionID, node.Name)
			c.JSON(http.StatusOK, gin.H{"name": node.Name, "upfId": node.UPF.UUID()})
			return
		}
	}
	c.JSON(http.StatusNotFound, gin.H{"error": "configured UPF not found"})
}
