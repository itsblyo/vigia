package com.itsblyo.vigia.alertas;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.crypto.factory.PasswordEncoderFactories;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.security.web.SecurityFilterChain;

/** El navegador recuerda la clave del panel, así que una web ajena podría aprovecharla: ver el filtro de origen. */
@Configuration
class Seguridad {

    @Bean
    SecurityFilterChain reglas(HttpSecurity http) throws Exception {
        return http
                // En lugar de un token CSRF, se rechaza todo cambio que el navegador marque como venido de otro sitio
                .csrf(c -> c.requireCsrfProtectionMatcher(p -> "POST".equals(p.getMethod())
                        && p.getHeader("Sec-Fetch-Site") != null && !"same-origin".equals(p.getHeader("Sec-Fetch-Site"))))
                .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .headers(h -> h.contentSecurityPolicy(c -> c.policyDirectives(
                        "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'")))
                .authorizeHttpRequests(r -> r.requestMatchers("/actuator/health/**", "/error").permitAll()
                        .anyRequest().authenticated())
                .httpBasic(Customizer.withDefaults())
                .build();
    }

    @Bean
    UserDetailsService usuarios(@Value("${vigia.clave-panel}") String clave) {
        var codificada = PasswordEncoderFactories.createDelegatingPasswordEncoder().encode(clave);
        return new InMemoryUserDetailsManager(User.withUsername("analista").password(codificada).roles("ANALISTA").build());
    }
}
