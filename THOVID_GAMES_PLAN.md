# ThoVid Games — Feature Plan

## Goal

Bring the **ThoVid Games** tab back to the main navigation and expand Games into a Premium creator feature. Premium members will be able to submit browser games; everyone who can access ThoVid Games can discover and play published games, view stats, and participate in the comments and ratings.

## How it will work

### 1. Creator upload (Premium only)

1. A signed-in Premium member opens **ThoVid Games** and chooses **Upload a game**.
2. They enter:
   - Game title (required)
   - Description (required)
   - Cover image / thumbnail
   - Game package (a ZIP containing an `index.html` and its local assets)
3. The server verifies the user's Firebase identity and current Premium entitlement. The browser must not be trusted to decide who is Premium.
4. The server validates the upload (file size, ZIP structure, entry count, paths, and allowed file types), then stores the game files in the configured Google Drive account.
5. Firebase stores the game's public metadata and the Drive file/folder identifiers. It does not store the game binary itself.
6. The game appears in the Games catalogue after upload succeeds.

### 2. Google Drive storage and browser playback

- Google Drive is the storage location, not the game website or the game runtime.
- The backend uses its Google Drive API credentials to upload and retrieve the game package. Drive credentials stay on the server and are never sent to visitors.
- When someone presses **Play**, the browser loads the game's `index.html` and assets through a dedicated game-serving endpoint.
- Games must run in a **separate isolated origin** (or an equivalently strict sandbox) inside a sandboxed iframe. Uploaded HTML is untrusted code; it must never execute with the same origin or privileges as the main ThoVid site.
- The game frame should not receive ThoVid login tokens, Firebase credentials, cookies, or unrestricted access to the parent page.
- The backend should set restrictive response headers and enforce upload/download limits. Do not use a public Google Drive preview page as the game player; it is not a reliable static-game host.

### 3. Game catalogue and details

Each game should show:
- Cover image
- Title and creator/channel
- Description
- View count
- Like and dislike counts
- Play button

A game details/play page should show the full description, creator, views, likes, dislikes, and comments.

### 4. Views, likes, dislikes, and comments

- **Views:** count a play when a game is opened; use a per-user/session deduplication rule so refreshing repeatedly does not inflate counts.
- **Likes/dislikes:** one vote per signed-in account per game. Choosing Like or Dislike updates that user's vote and the aggregate counts. Changing a vote moves it from one total to the other; it must not create duplicate votes.
- **Comments:** signed-in users can post comments. Store author UID, display name/channel, timestamp, and text. Validate length and sanitize rendered text. Add moderation/report/delete controls consistent with ThoVid's existing rules.
- Store counters and per-user vote records in Firebase using server-validated writes or Firebase rules that prevent users from editing aggregate counts directly.

### 5. Suggested Firebase data layout

```text
games/
  {gameId}/
    title
    description
    thumbnail
    ownerId
    channelId
    driveFolderId
    entryFile
    createdAt
    status
    views
    likes
    dislikes

gameVotes/
  {gameId}/{uid}: "like" | "dislike"

gameViewEvents/
  {gameId}/{uid-or-session-key}: timestamp

gameComments/
  {gameId}/{commentId}/
    uid
    author
    text
    createdAt
```

The exact rules and paths must be checked against the current Firebase rules before implementation.

### 6. Admin and safety controls

- Admin can review, hide, restore, or remove games.
- Users can report a game or comment.
- Enforce Premium at upload time on the server, and decide whether existing uploads remain published if the creator's Premium expires.
- Reject executable installers and unrelated file types. Accept only a game ZIP package with safe relative paths.
- Apply upload size and resource limits; do not allow path traversal, ZIP bombs, or arbitrary server-side execution.
- Provide a clear report and moderation process for malicious or inappropriate games.

## Implementation order

1. Restore the existing ThoVid Games navigation tab.
2. Build the Premium-only upload form and server-side entitlement check.
3. Add Google Drive upload and isolated game-serving endpoints.
4. Replace the old admin-only game form with the creator upload/catalogue flow.
5. Add game detail/player UI, descriptions, views, likes/dislikes, and comments.
6. Add moderation, Firebase rules, error handling, and end-to-end tests.

## Important deployment requirements

- Configure Google Drive API credentials and a dedicated storage folder on the backend.
- Configure a separate game-serving origin/domain with appropriate security headers.
- Deploy backend changes before enabling the upload button for users.
- Test with a non-Premium account, a Premium account, expired Premium, a valid ZIP game, an invalid ZIP, and multiple users voting/commenting.
- The existing legacy game records use a name/thumbnail/URL structure. Migration or compatibility handling is required before replacing that format.
