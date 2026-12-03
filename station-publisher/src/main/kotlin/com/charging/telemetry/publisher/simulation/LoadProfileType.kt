package com.charging.telemetry.publisher.simulation

enum class LoadProfileType {
    /** Ровная активность в течение суток. */
    CONSTANT,

    /** Суточный профиль: минимум ночью, пик около полудня. */
    DAY,
}
