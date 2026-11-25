package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"keyraft/internal/domain"
	"keyraft/internal/migrate"
	"keyraft/internal/registry"
)

const maxResponse = 10 << 20

type Client struct {
	base      string
	token     string
	transport *http.Client
}

func Connect(base, token string) (*Client, error) {
	u, err := url.Parse(strings.TrimRight(base, "/"))
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("invalid gateway URL")
	}
	return &Client{base: u.String(), token: token, transport: &http.Client{
		Timeout:       12 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (c *Client) Request(ctx context.Context, method, path string, input, output any) error {
	if !strings.HasPrefix(path, "/v1/") {
		return fmt.Errorf("invalid KeyRaft endpoint")
	}
	var body io.Reader
	if input != nil {
		raw, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" && strings.HasPrefix(path, "/v1/admin/") {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	res, err := c.transport.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusNoContent && output == nil {
		return nil
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, maxResponse+1))
	if err != nil {
		return err
	}
	if len(data) > maxResponse {
		return fmt.Errorf("%s response exceeded %d bytes", path, maxResponse)
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		var result failure
		if err := json.Unmarshal(data, &result); err == nil && result.Error != nil {
			return result.Error
		}
		return fmt.Errorf("%s %s returned HTTP %d", method, path, res.StatusCode)
	}
	if output == nil {
		return nil
	}
	return json.Unmarshal(data, output)
}

func (c *Client) Open(ctx context.Context, args registry.OpenRequest) (domain.View, error) {
	var out domain.View
	err := c.Request(ctx, http.MethodPost, "/v1/views", args, &out)
	if err == nil {
		err = out.Validate()
	}
	return out, err
}

func (c *Client) Page(ctx context.Context, id string, after int64, limit int) (domain.Page, error) {
	var out domain.Page
	err := c.Request(ctx, http.MethodGet, viewPath(id, after, limit), nil, &out)
	return out, err
}

func (c *Client) Release(ctx context.Context, id string) error {
	return c.Request(ctx, http.MethodDelete, "/v1/views/"+url.PathEscape(id), nil, nil)
}

func (c *Client) Renew(ctx context.Context, id string, ttl int) (domain.View, error) {
	var out domain.View
	args := map[string]int{"ttl_seconds": ttl}
	err := c.Request(ctx, http.MethodPut, "/v1/views/"+url.PathEscape(id), args, &out)
	return out, err
}

func (c *Client) Write(ctx context.Context, req domain.WriteRequest) (domain.Receipt, error) {
	var out domain.Receipt
	err := c.Request(ctx, http.MethodPost, "/v1/records", req, &out)
	if err == nil && (out.Request != req.Request || out.Client != req.Client || len(out.Versions) != len(req.Changes)) {
		return domain.Receipt{}, fmt.Errorf("receipt does not match request identity or size")
	}
	return out, err
}

func (c *Client) Receipt(ctx context.Context, client, request string) (domain.Receipt, error) {
	var out domain.Receipt
	path := "/v1/receipts/" + url.PathEscape(client) + "/" + url.PathEscape(request)
	err := c.Request(ctx, http.MethodGet, path, nil, &out)
	return out, err
}

func (c *Client) Audit(ctx context.Context, id string, after int64, limit int) (registry.Audit, error) {
	var out registry.Audit
	err := c.Request(ctx, http.MethodGet, "/v1/admin"+"/views/"+url.PathEscape(id)+"/audit"+sliceQuery(after, limit), nil, &out)
	return out, err
}

func (c *Client) Move(ctx context.Context, id int64) (domain.Move, error) {
	var out domain.Move
	err := c.Request(ctx, http.MethodGet, movePath(id), nil, &out)
	return out, err
}

func (c *Client) Start(ctx context.Context, p migrate.Plan) (domain.Move, error) {
	var out domain.Move
	err := c.Request(ctx, http.MethodPost, "/v1/admin/moves", p, &out)
	return out, err
}

func (c *Client) MoveAction(ctx context.Context, id int64, action string, limit int, out any) error {
	return c.Request(ctx, http.MethodPost, movePath(id)+"/"+url.PathEscape(action)+"?limit="+strconv.Itoa(limit), nil, out)
}

func movePath(id int64) string {
	return "/v1/admin/moves/" + strconv.FormatInt(id, 10)
}

func viewPath(id string, after int64, limit int) string {
	return "/v1/views/" + url.PathEscape(id) + sliceQuery(after, limit)
}

func sliceQuery(after int64, limit int) string {
	return "?after=" + strconv.FormatInt(after, 10) + "&limit=" + strconv.Itoa(limit)
}
