package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	stdlog "log"
	"net"
	"net/http"
	"net/http/httputil"
	urlpkg "net/url"
	"strings"
	"sync"
	"time"

	"github.com/golang/snappy"
	"github.com/pkg/errors"
	"github.com/seafileltd/dtable-db/utils"
	log "github.com/sirupsen/logrus"
)

var (
	// proxyLogger is the default logger for proxies.
	proxyLogger = stdlog.New(new(LoggerAdapter), "", 0)
)

// LoggerAdapter is an adapter that connects the stdlib logger to the logrus
// logger.
type LoggerAdapter struct{}

func (*LoggerAdapter) Write(data []byte) (int, error) {
	if len(data) > 0 && data[len(data)-1] == '\n' {
		data = data[:len(data)-1]
	}
	log.Error(string(data))
	return len(data), nil
}

// ProxyPool is a pool of reverse proxies.
type ProxyPool struct {
	mutex sync.Mutex
	pool  map[string]*Proxy
}

func NewProxyPool() *ProxyPool {
	return &ProxyPool{
		pool: make(map[string]*Proxy),
	}
}

type RedirectErr struct {
	location *urlpkg.URL
}

func (e *RedirectErr) Error() string {
	return "the request should redirect"
}

type Proxy struct {
	*httputil.ReverseProxy
	// internalRedirect if true, the proxy will handle the redirect internally without any perception from the client side.
	internalRedirect bool
}

type requestBody int

const bodyKey = requestBody(1)

func (p *Proxy) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	if p.internalRedirect {
		// The body can only be read once, so we store it to make the body available on the second forwarding
		if req.Body != nil {
			bodyBytes, _ := io.ReadAll(req.Body)
			req.Body = io.NopCloser(bytes.NewBuffer(bodyBytes))
			req = req.WithContext(context.WithValue(req.Context(), bodyKey, bodyBytes))
		}
	}

	p.ReverseProxy.ServeHTTP(rw, req)
}

// Get returns a proxy for the given shard.
// if internalRedirect is true, proxy will handle the redirect internally.
func (pp *ProxyPool) Get(url *urlpkg.URL, internalRedirect bool) *Proxy {
	pp.mutex.Lock()
	defer pp.mutex.Unlock()

	p, ok := pp.pool[url.Host]
	if !ok {
		rp := httputil.NewSingleHostReverseProxy(url)
		px := &Proxy{ReverseProxy: rp, internalRedirect: internalRedirect}

		px.ReverseProxy.ErrorLog = proxyLogger
		// internal process redirect status code.
		if px.internalRedirect {
			// When the original target server returns 302,
			// proxy.ModifyResponse will return a customized redirect error containing location,
			// proxy.ErrorHandler catches the error and modifies the request,
			// adds a "redirect" header field to it, and Serve it again.
			// At this point proxy.Director will detect the "redirect" field in the request header
			// and send the request to the final target server.
			px.ReverseProxy.ModifyResponse = func(response *http.Response) error {
				if response.StatusCode > 300 && response.StatusCode < 400 {
					location, err := response.Location()
					if err != nil {
						return err
					}
					return &RedirectErr{location: location}
				}

				return nil
			}
			px.ReverseProxy.Rewrite = func(request *httputil.ProxyRequest) {
				if redirect := request.In.Header.Get("redirect"); redirect != "" {
					request.In.Header.Del("redirect")
					u, _ := urlpkg.Parse(redirect)

					// rewind body
					if body := request.In.Context().Value(bodyKey); body != nil {
						if bodyBytes, ok := body.([]byte); ok {
							request.Out.Body = io.NopCloser(bytes.NewBuffer(bodyBytes))
						}
					}
					request.SetURL(u)
					request.Out.Host = u.Host
					return
				}
				request.SetURL(url)
				request.Out.Host = url.Host
			}
			px.ReverseProxy.ErrorHandler = func(writer http.ResponseWriter, request *http.Request, err error) {
				var redirect *RedirectErr
				if redirect, ok = err.(*RedirectErr); !ok {
					if !errors.Is(err, context.Canceled) {
						p.ErrorLog.Printf("http: proxy error: %v", err)
						writer.WriteHeader(http.StatusBadGateway)
					}
				} else {
					request.Header.Set("redirect", redirect.location.String())
					px.ReverseProxy.ServeHTTP(writer, request)
					return
				}
			}
		} else {
			px.ReverseProxy.Rewrite = func(request *httputil.ProxyRequest) {
				request.SetURL(url)
				request.Out.Host = url.Host
			}
			px.ReverseProxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
				if !errors.Is(err, context.Canceled) {
					p.ErrorLog.Printf("http: proxy error: %v", err)
					w.WriteHeader(http.StatusBadGateway)
				}
			}
		}
		px.ReverseProxy.Director = nil

		pp.pool[url.Host] = px
		p = px
	}

	return p
}

type AppHandler func(http.ResponseWriter, *http.Request) *utils.AppError

func (fn AppHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	appErr := fn(w, r)
	if appErr == nil {
		return
	}
	if appErr.Code/100 == 5 {
		log.Printf("%v %v: %v", r.Method, r.URL.Path, appErr.Error.Error())
	}

	w.WriteHeader(appErr.Code)
	errMsg := appErr.Message
	if !json.Valid([]byte(appErr.Message)) {
		errMsg = fmt.Sprintf("{\"error_message\":%q}", appErr.Message)
	}
	fmt.Fprintln(w, errMsg)
}

func EncodeJSON(x interface{}) []byte {
	data, _ := json.Marshal(x)
	return data
}

// ResponseWriter is a wrapper around http.ResponseWriter that stores the
// status code of the response.
type ResponseWriter struct {
	Writer http.ResponseWriter
	Code   int
}

func (w *ResponseWriter) Header() http.Header {
	return w.Writer.Header()
}

func (w *ResponseWriter) Write(data []byte) (int, error) {
	return w.Writer.Write(data)
}

func (w *ResponseWriter) WriteHeader(code int) {
	w.Writer.WriteHeader(code)
	w.Code = code
}

type LogMiddleware struct {
	logToStdout        bool
	slowQueryThreshold int64
	accessLog          *log.Logger
	slowLog            *log.Logger
}

func NewLogMiddleware(slowQueryThreshold int64, accessLog, slowLog *log.Logger) *LogMiddleware {
	return &LogMiddleware{
		slowQueryThreshold: slowQueryThreshold,
		accessLog:          accessLog,
		slowLog:            slowLog,
		logToStdout:        utils.LogToStdout(),
	}
}

func (l *LogMiddleware) LoggerMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		writer := &ResponseWriter{Writer: w, Code: http.StatusOK}
		next.ServeHTTP(writer, r)
		duration := time.Since(start).Milliseconds()

		xid := w.Header().Get("X-Data-Group-ID")
		if xid == "" {
			xid = w.Header().Get("X-Dtable-Sever-ID")
		} else if !strings.Contains(xid, "dtable-db") {
			xid = fmt.Sprintf("dtable-db-%s", xid)
		}
		msg := fmt.Sprintf("%q %q %q %d %.3f",
			r.Method,
			r.URL.Path,
			xid,
			writer.Code,
			float64(duration)/1000.0,
		)

		if l.accessLog != nil {
			l.accessLog.Print(msg)
		}
		if l.slowLog != nil && duration > l.slowQueryThreshold && !l.logToStdout {
			l.slowLog.Print(msg)
		}
	})
}

func (l *LogMiddleware) DtableServerLoggerMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		writer := &ResponseWriter{Writer: w, Code: http.StatusOK}
		next.ServeHTTP(writer, r)
		duration := time.Since(start).Milliseconds()

		url := r.URL.Path + "?" + r.URL.RawQuery
		msg := fmt.Sprintf("%s %s %d %.1fms",
			r.Method,
			url,
			writer.Code,
			float64(duration),
		)

		if l.accessLog != nil {
			l.accessLog.Print(msg)
		}
		if l.slowLog != nil && duration > l.slowQueryThreshold && !l.logToStdout {
			l.slowLog.Print(msg)
		}
	})
}

func PingCB(w http.ResponseWriter, _ *http.Request) *utils.AppError {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"ret":"pong"}`))
	return nil
}

func Compress(content []byte) []byte {
	buffer := &bytes.Buffer{}
	w := snappy.NewBufferedWriter(buffer)
	_, _ = w.Write(content)
	// writer should close before get bytes.
	_ = w.Close()
	return buffer.Bytes()
}

func Decompress(content []byte, writer io.Writer) error {
	r := snappy.NewReader(bytes.NewReader(content))
	_, err := io.Copy(writer, r)
	// is network error, we don't return it.
	if _, ok := err.(net.Error); ok {
		return nil
	}
	return err
}

func BaseHasNewVersion(db *sql.DB, uuid string, version int) (bool, error) {
	newVersion, err := getVersionFromDB(db, uuid, version)
	if err != nil {
		return false, err
	}
	if newVersion <= version {
		return false, nil
	}
	return true, nil
}

func getVersionFromDB(db *sql.DB, uuid string, version int) (int, error) {
	var newVersion int
	sqlStr := "SELECT op_id FROM operation_log WHERE op_id >= ? and dtable_uuid = ? " +
		"ORDER BY op_id DESC LIMIT 1"

	if db == nil {
		return version, fmt.Errorf("dtable database is not configured")
	}
	uuid = strings.Replace(uuid, "-", "", -1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	row := db.QueryRowContext(ctx, sqlStr, version, uuid)

	if err := row.Scan(&newVersion); err != nil {
		// the operation_log has been clear, we just return the current version.
		if errors.Is(err, sql.ErrNoRows) {
			return version, nil
		}
		return version, err
	}

	return newVersion, nil
}
