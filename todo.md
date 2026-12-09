## todos and planning

### models:
- User:
    - id: UUID,
    - username: String,
    - first_name: String,
    - second_name: String,
    - email: String,
    - hashedpassword: Hash,
    - chats: Set<Chat>

    - CreateUser:
        - username: String,
        - first_name: String,
        - second_name: String,
        - email: String,
        - password: String

    - UpdateUser:
        - username: String,
        - first_name: String,
        - second_name: String,
        - email: String,
        - hashedpassword: Hash,

    - DeleteUser:
        id: UUID

- Chat:
    - id: UUID,
    - name: String,
    - users: Set<User>
    - messages: Set<Message>

    - CreateChat:
        name: String,

    - UpdateChat:
        - name: String

    - DeleteChat:
        - id: UUID

    - DeleteUserFromChat:
        - chat_id: UUID,
        - user_id: UUID

    - DeleteMessageFromChat:
        - chat_id: UUID,
        - message_id: UUID

- Message:
    - id: UUID,
    - owner_id: UUID,
    - chat_id: UUID,
    - content: String,
    - time_sended: UTCTime,
    - modified_time: UTCTime

    - CreateMessage:
        - owner_id: UUID,
        - chat_id: UUID,
        - content: String,
        - time_sended: UTCTime

    - UpdateMessage:
        - message_id: UUID,
        - chat_id: UUID,
        - content: String

- Bot:
    - id: UUID,
    - owner_id: UUID,
    - username: String,
    - chats: Set<Chat>
