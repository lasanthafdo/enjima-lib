//
// Created by mjasoria on 2026-11-22.
//

#ifndef ENJIMA_NEXMARK_PERSON_EVENT_H
#define ENJIMA_NEXMARK_PERSON_EVENT_H

#include <algorithm>
#include <array>
#include <cassert>
#include <charconv>
#include <cstdint>
#include <cstring>
#include <spdlog/spdlog.h>
#include <string>
#include <string_view>
#include <type_traits>

namespace enjima::api::data_types {
    class NEXMarkPersonEvent {
    public:
        NEXMarkPersonEvent() : id_{0}, name_{}, timestamp_(0) {}

        NEXMarkPersonEvent(const std::uint32_t id, const std::string_view name, const std::uint64_t timestamp)
            : id_(id), name_{}, timestamp_(timestamp)
        {
            if (!name.empty()) {
                std::memcpy(name_.data(), name.data(), std::min(name.size(), name_.size() - 1));
            }
        }

        [[nodiscard]] std::uint32_t GetId() const
        {
            return id_;
        }

        [[nodiscard]] std::string_view GetName() const
        {
            return std::string_view{name_.data(), strnlen(name_.data(), name_.size())};
        }

        [[nodiscard]] std::uint64_t GetTimestamp() const
        {
            return timestamp_;
        }

        void SetTimestamp(const std::uint64_t timestamp)
        {
            timestamp_ = timestamp;
        }

        void SetIdAndName(const std::uint32_t id)
        {
            id_ = id;
            std::memcpy(name_.data(), nameBuf_.data(), std::min(kNamePrefix.size(), name_.size() - 1));
            const auto [ptr, ec] = std::to_chars(name_.data() + kNamePrefix.size(), name_.data() + name_.size(), id_);
            assert(ec == std::errc());
            *ptr = '\0';
            assert(GetName() == std::string_view(std::string{kNamePrefix}.append(std::to_string(id_))));
        }

    private:
        static constexpr std::string_view kNamePrefix = "Person_";
        inline static std::array<char, 32> nameBuf_ = [] {
            std::array<char, 32> temp{};
            std::memcpy(temp.data(), kNamePrefix.data(), kNamePrefix.size());
            return temp;
        }();

        std::uint32_t id_;
        std::array<char, 32> name_;
        std::uint64_t timestamp_;
    };
    static_assert(std::is_trivially_copyable_v<NEXMarkPersonEvent>);
}// namespace enjima::api::data_types

template<>
struct fmt::formatter<enjima::api::data_types::NEXMarkPersonEvent> : formatter<string_view> {
    template<typename FormatContext>
    auto format(const enjima::api::data_types::NEXMarkPersonEvent& event, FormatContext& ctx) const
    {
        return fmt::format_to(ctx.out(), "NEXMarkPersonEvent(id={}, name={}, timestamp={})", event.GetId(),
                event.GetName(), event.GetTimestamp());
    }
};

#endif//ENJIMA_NEXMARK_PERSON_EVENT_H
