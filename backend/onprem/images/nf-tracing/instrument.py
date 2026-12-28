#!/usr/bin/env python3
"""Inject cityverse.local/nftrace into staged NF sources.

usage: instrument.py NF SOURCE_DIR [OPENAPI_DIR]

Run it on a staged copy after the CityVerse patches. OPENAPI_DIR is the staged
free5gc/openapi copy the build replaces the module with; UPF takes none.
Every anchor must match an exact number of times, otherwise nothing is written.
A second run over an unchanged result does nothing.
"""
import hashlib
import json
import re
import sys
from pathlib import Path

SBI = ("amf", "smf", "pcf", "nrf", "nssf", "ausf", "udm", "udr")
MARKER = ".nftrace-instrumented.json"
IMPORT = 'import "cityverse.local/nftrace"\n'


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


class Tree:
    def __init__(self, root):
        self.root = Path(root)
        self.files = {}
        marker = self.root / MARKER
        self.done = marker.exists()
        if self.done:
            record = json.loads(marker.read_text(encoding="utf-8"))
            changed = [name for name, sha in record["files"].items() if digest(self.root / name) != sha]
            if record["script"] != digest(Path(__file__)) or changed:
                sys.exit(f"drift: {self.root} no longer matches its instrumentation record {changed}")

    def text(self, name):
        if name not in self.files:
            path = self.root / name
            if not path.is_file():
                sys.exit(f"drift: {path} is missing")
            self.files[name] = path.read_bytes().decode("utf-8").replace("\r\n", "\n")
            if "cityverse.local/nftrace" in self.files[name]:
                sys.exit(f"drift: {path} is instrumented but has no record; stage it again")
        return self.files[name]

    def sub(self, name, pattern, repl, count=1, flags=0):
        result, found = re.subn(pattern, repl, self.text(name), flags=flags)
        if found != count:
            sys.exit(f"drift: {self.root / name}: expected {count} of {pattern!r}, found {found}")
        self.files[name] = result

    def replace(self, name, old, new, count=1):
        self.sub(name, re.escape(old), lambda _: new, count)

    def before(self, name, anchor, line):
        """Insert a line above the anchor line, at the same indentation."""
        self.sub(name, rf"(?m)^(\t*){re.escape(anchor)}$", lambda m: f"{m[1]}{line}\n{m[0]}")

    def carry(self, name, callee, arguments, count=1):
        """go f(a, b) -> go nftrace.Carry2(f)(a, b)"""
        self.replace(name, f"\tgo {callee}(", f"\tgo nftrace.Carry{arguments}({callee})(", count)

    def carry_func(self, name, count):
        """go func() {...}() -> go nftrace.Carry0(func() {...})()"""
        self.sub(name, r"(?ms)^(\t+)go func\(\) \{\n(.*?)\n\1\}\(\)$",
                 lambda m: f"{m[1]}go nftrace.Carry0(func() {{\n{m[2]}\n{m[1]}}})()", count)

    def save(self):
        record = {}
        for name, text in self.files.items():
            text, found = re.subn(r"(?m)^package \w+.*\n", lambda m: f"{m[0]}\n{IMPORT}", text, count=1)
            if found != 1:
                sys.exit(f"drift: {self.root / name} has no package clause")
            (self.root / name).write_bytes(text.encode("utf-8"))
            record[name] = digest(self.root / name)
        (self.root / MARKER).write_text(
            json.dumps({"script": digest(Path(__file__)), "files": record}, indent=2) + "\n", encoding="utf-8")


def openapi(tree):
    """Replace the SDK's URL- and address-recording tracing with one client span per call."""
    name = "client.go"
    tree.replace(name, "otelhttp.NewTransport(", "http.RoundTripper(", 2)
    for line in ('\t"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"\n',
                 '\t"go.opentelemetry.io/contrib/instrumentation/net/http/httptrace/otelhttptrace"\n',
                 '\t"net/http/httptrace"\n',
                 "\tctx = httptrace.WithClientTrace(ctx, otelhttptrace.NewClientTrace(ctx))\n"):
        tree.replace(name, line, "")
    tree.replace(name, "func CallAPI(", "func untracedCallAPI(")
    tree.files[name] += """
// CallAPI sends the request inside a client span.
func CallAPI(cfg Configuration, request *http.Request) (*http.Response, error) {
	return nftrace.Do(request, func(r *http.Request) (*http.Response, error) { return untracedCallAPI(cfg, r) })
}
"""


def amf(tree):
    dispatcher = "internal/ngap/dispatcher.go"
    tree.replace(dispatcher, "func Dispatch(conn net.Conn, msg []byte) {\n", """\
func Dispatch(conn net.Conn, msg []byte) {
	if len(msg) == 0 { // connection closed, not a message
		untracedDispatch(conn, msg)
		return
	}
	nftrace.Receive(func() { untracedDispatch(conn, msg) })
}

func untracedDispatch(conn net.Conn, msg []byte) {
""")
    tree.replace(dispatcher, "\tdecoded, err := ngapMessage.Parse(msg)\n",
                 "\tdecoded, err := ngapMessage.Parse(msg)\n\tnftrace.Message(decoded)\n")
    for log, span in (("Authentication procedure", "authentication"),
                      ("Handle Authentication Response", "authentication_response"),
                      ("Handle Authentication Failure", "authentication_failure"),
                      ("Handle Security Mode Complete", "security_mode_complete")):
        tree.before("internal/gmm/handler.go", f'ue.GmmLog.Info("{log}")', f'defer nftrace.Enter("amf.{span}")()')
    tree.carry_func("internal/sbi/processor/callback.go", 3)


def smf(tree):
    tree.replace("internal/pfcp/udp/udp.go", "\treturn Server.WriteRequestTo(sndMsg, addr)\n", """\
	datagram, _ := sndMsg.Marshal() // for the correlation digest; a failure resurfaces below
	return nftrace.PFCPRequest(uint8(sndMsg.Header.MessageType), sndMsg.Header.SequenceNumber, datagram,
		func() (*pfcpUdp.Message, error) { return Server.WriteRequestTo(sndMsg, addr) })
""")
    tree.replace("internal/pfcp/dispatcher.go", "func Dispatch(msg *pfcpUdp.Message) {\n", """\
func Dispatch(msg *pfcpUdp.Message) {
	header := msg.PfcpMessage.Header
	nftrace.PFCPHandle(uint8(header.MessageType), header.SequenceNumber, nil, func() { untracedDispatch(msg) })
}

func untracedDispatch(msg *pfcpUdp.Message) {
""")

    processor = "internal/sbi/processor/"
    datapath = processor + "datapath.go"
    tree.carry(datapath, "establishPfcpSession", 3)
    tree.carry(datapath, "modifyExistingPfcpSession", 4, 2)
    tree.carry(datapath, "deletePfcpSession", 3, 2)
    ulcl = processor + "ulcl_procedure.go"
    tree.carry(ulcl, "establishPfcpSession", 3)
    tree.carry(ulcl, "modifyExistingPfcpSession", 4, 4)
    tree.carry_func(processor + "pdu_session.go", 1)
    tree.carry(processor + "sm_common.go", "p.sendSMContextStatusNotificationAndRemoveSMContext", 2)
    tree.carry(processor + "policy_delivery.go", "deliverPolicyReport", 5, 2)
    tree.carry(processor + "policy_update.go", "p.sendPolicyModification", 2)
    # ToBeAssociatedWithUPF is left alone: it heartbeats for the life of the UPF.
    tree.carry("internal/sbi/api_upi.go", "s.Processor().ReleaseAllResourcesOfUPF", 1)
    tree.carry("internal/context/sm_context.go", "notifCb", 2)

    tree.replace(processor + "oam_session_qer.go", "client.Get(", "nftrace.Get(client, ")
    tree.replace("internal/sbi/consumer/bsf_service.go", "client.Do(req)", "nftrace.Do(req, client.Do)")


def pcf(tree):
    processor = "internal/sbi/processor/"
    tree.carry(processor + "policyauthorization.go", "p.SendSMPolicyUpdateNotification", 2, 5)
    tree.carry(processor + "notifier.go", "p.SendSMPolicyUpdateNotification", 2)
    af = processor + "cityverse_af.go"
    if (tree.root / af).is_file():  # only the opt-in dynamic PCC patch adds it
        tree.carry(af, "citySendTermination", 2)
        tree.replace(af, "cityNotifyClient.Do(req)", "nftrace.Do(req, cityNotifyClient.Do)")
    tree.replace("internal/sbi/consumer/bsf_service.go", "client.Do(req)", "nftrace.Do(req, client.Do)", 3)


def udm(tree):
    tree.carry_func("internal/sbi/processor/ue_context_management.go", 2)


def udr(tree):
    callback = "internal/sbi/processor/callback.go"
    tree.carry(callback, "SendOnDataChangeNotify", 2)
    tree.carry(callback, "SendPolicyDataChangeNotification", 1)
    tree.carry(callback, "SendInfluenceDataUpdateNotification", 3)


def upf(tree):
    server = "internal/pfcp/pfcp.go"
    handle = "nftrace.PFCPHandle(msg.MessageType(), msg.Sequence(), rcvPkt.Buf, func() { "
    tree.replace(server, "err = s.reqDispacher(msg, rcvPkt.RemoteAddr)\n",
                 handle + "err = s.reqDispacher(msg, rcvPkt.RemoteAddr) })\n")
    # The response span links to the span that sent the request.
    tree.replace(server, "err = s.rspDispacher(msg, rcvPkt.RemoteAddr, req)\n",
                 handle + "err = s.rspDispacher(msg, rcvPkt.RemoteAddr, req) }, tx.nfSent)\n")
    transaction = "internal/pfcp/transaction.go"
    tree.replace(transaction, "\tretransCount   uint8\n",
                 "\tretransCount   uint8\n\tnfSent         nftrace.Link\n")
    tree.replace(transaction, "\t_, err = tx.server.conn.WriteTo(b, tx.raddr)\n", """\
	tx.nfSent, err = nftrace.PFCPSend(req.MessageType(), tx.seq, b, func() error {
		_, writeErr := tx.server.conn.WriteTo(b, tx.raddr)
		return writeErr
	})
""")


def main(argv):
    if len(argv) not in (3, 4) or argv[1] not in (*SBI, "upf") or (argv[1] != "upf" and len(argv) != 4):
        sys.exit(__doc__)
    nf = argv[1]
    source = Tree(argv[2])
    trees = [source]
    if not source.done:
        source.before("cmd/main.go", "app := cli.NewApp()", f'defer nftrace.Init("{nf}")()')
        if nf in SBI:
            source.replace("internal/sbi/server.go", "logger_util.NewGinWithLogrus(logger.GinLog)",
                           "nftrace.Engine(logger_util.NewGinWithLogrus(logger.GinLog))")
        specific = {"amf": amf, "smf": smf, "pcf": pcf, "udm": udm, "udr": udr, "upf": upf}.get(nf)
        if specific:
            specific(source)
    if nf != "upf":
        shared = Tree(argv[3])
        trees.append(shared)
        if not shared.done:
            openapi(shared)
    # Both trees are fully matched before either one is written.
    for tree in trees:
        if not tree.done:
            tree.save()


if __name__ == "__main__":
    main(sys.argv)
