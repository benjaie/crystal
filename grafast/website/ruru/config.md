# Configuration

Configuration for Ruru is managed via a [Graphile Config
preset](https://star.graphile.org/graphile-config/preset), and uses the `ruru`
scope:

```ts title="graphile.config.ts"
import type {} from "ruru";

const preset: GraphileConfig.Preset = {
  ruru: {
    /* options here */
  },
};

export default preset;
```

## Reference

<!-- START:OPTIONS:ruru -->

```ts
{
  clientConfig?: RuruClientConfig;
  enableProxy?: boolean;
  endpoint?: string;
  htmlParts?: {
    metaTags?: string | ((original: string, clientConfig: BakedRuruClientConfig, serverConfig: RuruConfig, htmlParts: RuruHTMLParts, key: keyof RuruHTMLParts) => string) | undefined;
    titleTag?: string | ((original: string, clientConfig: BakedRuruClientConfig, serverConfig: RuruConfig, htmlParts: RuruHTMLParts, key: keyof RuruHTMLParts) => string) | undefined;
    ... 5 more ...;
    bodyInitScript?: string | ... 1 more ... | undefined;
  };
  port?: number;
  staticPath?: string;
  subscriptionEndpoint?: string;
  subscriptions?: boolean;
}
```

### ruru.clientConfig

Type: `RuruClientConfig | undefined`

Will be serialized and sent to the client

#### ruru.clientConfig.debugTools

Type: `("explain" | "plan")[] | undefined`

The list of debug tools available to the user.

explain - output the SQL executed
plan - output the plan executed

#### ruru.clientConfig.editorTheme

Type:

```ts
{
  dark: MonacoTheme;
  light: MonacoTheme;
} | undefined
```

Sets the color theme for the monaco editors.

#### ruru.clientConfig.forcedTheme

Type: `"light" | "dark" | "system" | undefined`

`forcedTheme` allows enforcement of a specific theme for GraphiQL.
This is useful when you want to make sure that GraphiQL is always
rendered with a specific theme.

#### ruru.clientConfig.defaultHeaders

Type: `string | undefined`

Headers to be set when opening a new tab.

#### ruru.clientConfig.defaultQuery

Type: `string | undefined`

The initial content of the operation editor when loading GraphiQL and there is
no saved query in storage and no `initialQuery` prop.

This value is used only for the first tab. Additional tabs will open with
an empty operation editor.

#### ruru.clientConfig.responseTooltip

Type: `ResponseTooltipType | undefined`

Customize the tooltip when hovering over properties in the response editor.

#### ruru.clientConfig.maxHistoryLength

Type: `number | undefined`

The maximum number of executed operations to store.

#### ruru.clientConfig.schemaDescription

Type: `boolean | undefined`

Can be used to set the equally named option for introspecting a GraphQL
server.

#### ruru.clientConfig.inputValueDeprecation

Type: `boolean | undefined`

Can be used to set the equally named option for introspecting a GraphQL
server.

#### ruru.clientConfig.showPersistHeadersSettings

Type: `boolean | undefined`

Indicates if settings for persisting headers should appear in the
settings modal.

#### ruru.clientConfig.isHeadersEditorEnabled

Type: `boolean | undefined`

Toggle if the headers' editor should be shown inside the editor tools.

#### ruru.clientConfig.className

Type: `string | undefined`

Additional class names which will be appended to the container element.

#### ruru.clientConfig.eventSourceInit

Type: `RuruEventSourceInit | undefined`

Will be passed to `new EventSource(url, eventSourceInit)`.

Per the specification, the only option is `withCredentials`; however, some
implementations support additional options. For example:

- `reconnectInterval: 1000`
- `maxReconnectAttempts: 3`

### ruru.enableProxy

Type: `boolean | undefined`

### ruru.endpoint

Type: `string | undefined`

The URL to the GraphQL endpoint. (http:// or https://)

### ruru.htmlParts

Type:

```ts
{
  metaTags?: string | ((original: string, clientConfig: BakedRuruClientConfig, serverConfig: RuruConfig, htmlParts: RuruHTMLParts, key: keyof RuruHTMLParts) => string) | undefined;
  titleTag?: string | ((original: string, clientConfig: BakedRuruClientConfig, serverConfig: RuruConfig, htmlParts: RuruHTMLParts, key: keyof RuruHTMLParts) => string) | undefined;
  ... 5 more ...;
  bodyInitScript?: string | ... 1 more ... | undefined;
} | undefined
```

Override the HTML parts that are used to build the Ruru

#### ruru.htmlParts.metaTags

Type: `string | ((original: string, clientConfig: BakedRuruClientConfig, serverConfig: RuruConfig, htmlParts: RuruHTMLParts, key: keyof RuruHTMLParts) => string) | undefined`

`<meta />` tags to add to the `<head>` of the HTML page; by default this
is `<meta charset="utf-8" />`

#### ruru.htmlParts.titleTag

Type: `string | ((original: string, clientConfig: BakedRuruClientConfig, serverConfig: RuruConfig, htmlParts: RuruHTMLParts, key: keyof RuruHTMLParts) => string) | undefined`

The `<title>...</title>` tag to include in the HTML page.

#### ruru.htmlParts.styleTags

Type: `string | ((original: string, clientConfig: BakedRuruClientConfig, serverConfig: RuruConfig, htmlParts: RuruHTMLParts, key: keyof RuruHTMLParts) => string) | undefined`

`<style>` tags in the head of the HTML (or `<link rel="stylesheet" ... />`
if you prefer)

#### ruru.htmlParts.configScript

Type: `string | ((original: string, clientConfig: BakedRuruClientConfig, serverConfig: RuruConfig, htmlParts: RuruHTMLParts, key: keyof RuruHTMLParts) => string) | undefined`

`<script>` tag before all others that sets RURU_CONFIG.

#### ruru.htmlParts.headerScripts

Type: `string | ((original: string, clientConfig: BakedRuruClientConfig, serverConfig: RuruConfig, htmlParts: RuruHTMLParts, key: keyof RuruHTMLParts) => string) | undefined`

`<script>` tags to put in the header; by default this installs `prettier`.

#### ruru.htmlParts.bodyContent

Type: `string | ((original: string, clientConfig: BakedRuruClientConfig, serverConfig: RuruConfig, htmlParts: RuruHTMLParts, key: keyof RuruHTMLParts) => string) | undefined`

Any non-`<script>` tags to put in the `<body>` tag - you _must_ ensure
that this contains `<div id="ruru-root"></div>` for Ruru to be mounted into.

#### ruru.htmlParts.bodyScripts

Type: `string | ((original: string, clientConfig: BakedRuruClientConfig, serverConfig: RuruConfig, htmlParts: RuruHTMLParts, key: keyof RuruHTMLParts) => string) | undefined`

`<script>` tags to add below the `bodyContent` in the HTML `<body>`. By
default this is the Ruru bundle, but you might consider replacing it with a
`<script src="..."></script>` to enable better browser caching, or even
replace with your own custom Ruru bundle.

#### ruru.htmlParts.bodyInitScript

Type: `string | ((original: string, clientConfig: BakedRuruClientConfig, serverConfig: RuruConfig, htmlParts: RuruHTMLParts, key: keyof RuruHTMLParts) => string) | undefined`

The very last `<script>` tag in the HTML `<body>`; this is what triggers
Ruru to start running.

### ruru.port

Type: `number | undefined`

The port for `ruru` CLI to listen on.

### ruru.staticPath

Type: `string | undefined`

Ruru's static assets must be served for Ruru to work. Pass the URL to the
root of this folder; it must end in a slash. Defaults to
`https://unpkg.com/ruru@${version}/static/` in most places, though the CLI
defaults to `/ruru-static/` since it serves its own files.

### ruru.subscriptionEndpoint

Type: `string | undefined`

The URL to the GraphQL subscriptions endpoint. (ws:// or wss://)

### ruru.subscriptions

Type: `boolean | undefined`

<!-- END:OPTIONS:ruru -->
